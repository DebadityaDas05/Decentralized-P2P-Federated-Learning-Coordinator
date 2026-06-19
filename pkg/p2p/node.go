package p2p

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
	"github.com/multiformats/go-multiaddr"
)

const (
	ControlTopicName = "p2p-fl-control"
	WeightsProtocol  = protocol.ID("/p2p-fl/weights/1.0.0")
	UpdateProtocol   = protocol.ID("/p2p-fl/update/1.0.0")
)

type ControlMsgType int

const (
	MsgRoundStart ControlMsgType = iota
	MsgRoundEnd
)

type ControlMessage struct {
	Type       ControlMsgType `json:"type"`
	Round      int32          `json:"round"`
	Coordinator string         `json:"coordinator"` // Peer ID of the round aggregator
}

// PeerUpdate represents an update received from a peer over direct stream.
type PeerUpdate struct {
	PeerID     string
	Round      int32
	NumSamples int64
	Weights    []float32
}

// P2PNode handles all decentralized networking.
type P2PNode struct {
	Host          host.Host
	PubSub        *pubsub.PubSub
	ControlTopic  *pubsub.Topic
	ControlSub    *pubsub.Subscription
	Ctx           context.Context
	Cancel        context.CancelFunc
	PeersMu       sync.RWMutex
	KnownPeers    map[peer.ID]struct{}
	
	// Callback hooks for upper layer daemon logic
	OnControlMessage func(msg ControlMessage)
	OnWeightsRequest func() (round int32, weights []float32)
	OnPeerUpdate     func(update PeerUpdate)
}

// NewP2PNode initializes and starts a libp2p host.
func NewP2PNode(listenPort int) (*P2PNode, error) {
	ctx, cancel := context.WithCancel(context.Background())

	// Create listen address
	sourceMultiAddr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", listenPort))
	if err != nil {
		cancel()
		return nil, err
	}

	// Create libp2p Host
	h, err := libp2p.New(
		libp2p.ListenAddrs(sourceMultiAddr),
		libp2p.NATPortMap(), // Automatically setup NAT port mapping
	)
	if err != nil {
		cancel()
		return nil, err
	}

	// Initialize GossipSub PubSub router
	ps, err := pubsub.NewGossipSub(ctx, h)
	if err != nil {
		cancel()
		return nil, err
	}

	node := &P2PNode{
		Host:       h,
		PubSub:     ps,
		Ctx:        ctx,
		Cancel:     cancel,
		KnownPeers: make(map[peer.ID]struct{}),
	}

	// Set stream handlers
	h.SetStreamHandler(WeightsProtocol, node.handleWeightsStream)
	h.SetStreamHandler(UpdateProtocol, node.handleUpdateStream)

	return node, nil
}

// StartControlPubSub joins the GossipSub topic and starts listening for control signals.
func (n *P2PNode) StartControlPubSub() error {
	topic, err := n.PubSub.Join(ControlTopicName)
	if err != nil {
		return err
	}
	n.ControlTopic = topic

	sub, err := topic.Subscribe()
	if err != nil {
		return err
	}
	n.ControlSub = sub

	go n.listenControlLoop()
	return nil
}

func (n *P2PNode) listenControlLoop() {
	for {
		msg, err := n.ControlSub.Next(n.Ctx)
		if err != nil {
			if n.Ctx.Err() != nil {
				return // node stopped
			}
			log.Printf("[P2P] Error reading from control subscription: %v", err)
			continue
		}

		// Don't process our own messages
		if msg.ReceivedFrom == n.Host.ID() {
			continue
		}

		var ctrlMsg ControlMessage
		if err := json.Unmarshal(msg.Data, &ctrlMsg); err != nil {
			log.Printf("[P2P] Error unmarshaling control message: %v", err)
			continue
		}

		if n.OnControlMessage != nil {
			n.OnControlMessage(ctrlMsg)
		}
	}
}

// BroadcastControlMessage publishes a state change to the GossipSub topic.
func (n *P2PNode) BroadcastControlMessage(msg ControlMessage) error {
	if n.ControlTopic == nil {
		return fmt.Errorf("control topic not joined")
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	return n.ControlTopic.Publish(n.Ctx, data)
}

// SetupDiscovery sets up mDNS local discovery.
func (n *P2PNode) SetupDiscovery() error {
	service := mdns.NewMdnsService(n.Host, "p2p-fl-discovery", &discoveryNotifee{node: n})
	return service.Start()
}

type discoveryNotifee struct {
	node *P2PNode
}

func (d *discoveryNotifee) HandlePeerFound(pi peer.AddrInfo) {
	d.node.PeersMu.Lock()
	defer d.node.PeersMu.Unlock()

	if pi.ID == d.node.Host.ID() {
		return
	}

	if _, exists := d.node.KnownPeers[pi.ID]; exists {
		return
	}

	d.node.KnownPeers[pi.ID] = struct{}{}
	log.Printf("[P2P] Discovered new peer: %s", pi.ID.String())

	// Connect to the peer
	ctx, cancel := context.WithTimeout(d.node.Ctx, 5*time.Second)
	defer cancel()
	if err := d.node.Host.Connect(ctx, pi); err != nil {
		log.Printf("[P2P] Failed to connect to peer %s: %v", pi.ID.String(), err)
		delete(d.node.KnownPeers, pi.ID)
	} else {
		log.Printf("[P2P] Connected to discovered peer %s", pi.ID.String())
	}
}

// Direct P2P Stream handlers

// handleWeightsStream serves the current global weights to requester peers.
func (n *P2PNode) handleWeightsStream(s network.Stream) {
	defer s.Close()

	if n.OnWeightsRequest == nil {
		log.Printf("[P2P] Weights request handler callback is nil")
		return
	}

	round, weights := n.OnWeightsRequest()
	numWeights := int32(len(weights))

	// Protocol format:
	// 4 bytes: round (int32)
	// 4 bytes: numWeights (int32)
	// numWeights * 4 bytes: weights ([]float32)

	buf := make([]byte, 8)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(round))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(numWeights))

	if _, err := s.Write(buf); err != nil {
		log.Printf("[P2P] Error writing round metadata to stream: %v", err)
		return
	}

	// Write weights slice as raw binary
	weightsBuf := make([]byte, numWeights*4)
	for i := 0; i < int(numWeights); i++ {
		binary.LittleEndian.PutUint32(weightsBuf[i*4:(i+1)*4], math.Float32bits(weights[i]))
	}

	if _, err := s.Write(weightsBuf); err != nil {
		log.Printf("[P2P] Error writing weights to stream: %v", err)
		return
	}
}

// RequestWeights connects to a peer and downloads the global weights.
func (n *P2PNode) RequestWeights(peerID peer.ID) (int32, []float32, error) {
	ctx, cancel := context.WithTimeout(n.Ctx, 15*time.Second)
	defer cancel()

	s, err := n.Host.NewStream(ctx, peerID, WeightsProtocol)
	if err != nil {
		return 0, nil, err
	}
	defer s.Close()

	// Read round and numWeights
	metaBuf := make([]byte, 8)
	if _, err := io.ReadFull(s, metaBuf); err != nil {
		return 0, nil, fmt.Errorf("failed to read weights metadata: %w", err)
	}

	round := int32(binary.LittleEndian.Uint32(metaBuf[0:4]))
	numWeights := int32(binary.LittleEndian.Uint32(metaBuf[4:8]))

	// Read weights buffer
	weightsBuf := make([]byte, numWeights*4)
	if _, err := io.ReadFull(s, weightsBuf); err != nil {
		return 0, nil, fmt.Errorf("failed to read weights values: %w", err)
	}

	weights := make([]float32, numWeights)
	for i := 0; i < int(numWeights); i++ {
		bits := binary.LittleEndian.Uint32(weightsBuf[i*4 : (i+1)*4])
		weights[i] = math.Float32frombits(bits)
	}

	return round, weights, nil
}

// handleUpdateStream processes local training updates pushed by worker peers.
func (n *P2PNode) handleUpdateStream(s network.Stream) {
	defer s.Close()

	if n.OnPeerUpdate == nil {
		log.Printf("[P2P] Peer update handler callback is nil")
		return
	}

	// Protocol format:
	// 4 bytes: peerID length (int32)
	// Var bytes: peerID (string)
	// 4 bytes: round (int32)
	// 8 bytes: numSamples (int64)
	// 4 bytes: numWeights (int32)
	// numWeights * 4 bytes: weights ([]float32)

	var peerIDLen int32
	if err := binary.Read(s, binary.LittleEndian, &peerIDLen); err != nil {
		log.Printf("[P2P] Error reading PeerID length: %v", err)
		return
	}

	peerIDBuf := make([]byte, peerIDLen)
	if _, err := io.ReadFull(s, peerIDBuf); err != nil {
		log.Printf("[P2P] Error reading PeerID string: %v", err)
		return
	}
	peerID := string(peerIDBuf)

	var round int32
	if err := binary.Read(s, binary.LittleEndian, &round); err != nil {
		log.Printf("[P2P] Error reading round: %v", err)
		return
	}

	var numSamples int64
	if err := binary.Read(s, binary.LittleEndian, &numSamples); err != nil {
		log.Printf("[P2P] Error reading numSamples: %v", err)
		return
	}

	var numWeights int32
	if err := binary.Read(s, binary.LittleEndian, &numWeights); err != nil {
		log.Printf("[P2P] Error reading numWeights: %v", err)
		return
	}

	weightsBuf := make([]byte, numWeights*4)
	if _, err := io.ReadFull(s, weightsBuf); err != nil {
		log.Printf("[P2P] Error reading weights values: %v", err)
		return
	}

	weights := make([]float32, numWeights)
	for i := 0; i < int(numWeights); i++ {
		bits := binary.LittleEndian.Uint32(weightsBuf[i*4 : (i+1)*4])
		weights[i] = math.Float32frombits(bits)
	}

	n.OnPeerUpdate(PeerUpdate{
		PeerID:     peerID,
		Round:      round,
		NumSamples: numSamples,
		Weights:    weights,
	})
}

// SendUpdate connects directly to the coordinator peer and uploads our weights.
func (n *P2PNode) SendUpdate(coordinatorID peer.ID, update PeerUpdate) error {
	ctx, cancel := context.WithTimeout(n.Ctx, 15*time.Second)
	defer cancel()

	s, err := n.Host.NewStream(ctx, coordinatorID, UpdateProtocol)
	if err != nil {
		return err
	}
	defer s.Close()

	// Write peer ID length and peer ID
	peerIDBytes := []byte(update.PeerID)
	peerIDLen := int32(len(peerIDBytes))

	if err := binary.Write(s, binary.LittleEndian, peerIDLen); err != nil {
		return fmt.Errorf("failed to write PeerID length: %w", err)
	}
	if _, err := s.Write(peerIDBytes); err != nil {
		return fmt.Errorf("failed to write PeerID: %w", err)
	}

	// Write round and numSamples
	if err := binary.Write(s, binary.LittleEndian, update.Round); err != nil {
		return fmt.Errorf("failed to write round: %w", err)
	}
	if err := binary.Write(s, binary.LittleEndian, update.NumSamples); err != nil {
		return fmt.Errorf("failed to write numSamples: %w", err)
	}

	// Write numWeights and weights
	numWeights := int32(len(update.Weights))
	if err := binary.Write(s, binary.LittleEndian, numWeights); err != nil {
		return fmt.Errorf("failed to write numWeights: %w", err)
	}

	weightsBuf := make([]byte, numWeights*4)
	for i := 0; i < int(numWeights); i++ {
		binary.LittleEndian.PutUint32(weightsBuf[i*4:(i+1)*4], math.Float32bits(update.Weights[i]))
	}

	if _, err := s.Write(weightsBuf); err != nil {
		return fmt.Errorf("failed to write weights data: %w", err)
	}

	return nil
}

// Close terminates the host.
func (n *P2PNode) Close() error {
	n.Cancel()
	if n.ControlTopic != nil {
		n.ControlTopic.Close()
	}
	return n.Host.Close()
}
