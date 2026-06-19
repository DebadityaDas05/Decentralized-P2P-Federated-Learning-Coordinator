package node

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/debaditya-das/p2p-fl/pkg/aggregation"
	grpc_pb "github.com/debaditya-das/p2p-fl/pkg/grpc"
	"github.com/debaditya-das/p2p-fl/pkg/p2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"google.golang.org/grpc"
)

type DaemonState string

const (
	StateIdle          DaemonState = "Idle"
	StateSyncing       DaemonState = "SynchronizingWeights"
	StateLocalTraining DaemonState = "LocalTraining"
	StateAggregating   DaemonState = "Aggregating"
)

// Daemon coordinates local gRPC client, P2P network, and weights aggregation.
type Daemon struct {
	grpc_pb.UnimplementedMLServiceServer

	// Settings
	Role            string // "coordinator" or "worker"
	P2PPort         int
	GRPCPort        int
	HTTPPort        int
	AggStrategy     string // "fedavg", "median", "trimmed_mean", "cosine"
	MinUpdates      int    // minimum updates required for aggregation
	
	// Networking
	P2PNode *p2p.P2PNode
	
	// State Machine
	State     DaemonState
	StateMu   sync.RWMutex
	Round     int32
	Weights   []float32
	BaseModel []float32 // Weights at the start of the current round

	// Coordinator specific state
	UpdatesQueue []aggregation.LocalUpdate
	QueueMu      sync.Mutex

	// Local Client Sync
	ClientConnected bool
	EventChans      map[string]chan *grpc_pb.Event
	ChansMu         sync.RWMutex

	// Metrics
	AggHistory     []map[string]interface{}
	HistoryMu      sync.RWMutex
	StartTime      time.Time
	LastAggTime    time.Time
}

// NewDaemon initializes a new daemon instance.
func NewDaemon(role string, p2pPort, grpcPort, httpPort int, aggStrategy string, minUpdates int, initialWeights []float32) *Daemon {
	return &Daemon{
		Role:         role,
		P2PPort:      p2pPort,
		GRPCPort:     grpcPort,
		HTTPPort:     httpPort,
		AggStrategy:  aggStrategy,
		MinUpdates:   minUpdates,
		State:        StateIdle,
		Round:        0,
		Weights:      initialWeights,
		BaseModel:    initialWeights,
		EventChans:   make(map[string]chan *grpc_pb.Event),
		StartTime:    time.Now(),
		UpdatesQueue: make([]aggregation.LocalUpdate, 0),
		AggHistory:   make([]map[string]interface{}, 0),
	}
}

// Start launches the Daemon.
func (d *Daemon) Start(bootstrapAddr string) error {
	var err error
	d.P2PNode, err = p2p.NewP2PNode(d.P2PPort)
	if err != nil {
		return fmt.Errorf("failed to start P2P node: %w", err)
	}

	// Wire up callback hooks from P2P node
	d.P2PNode.OnWeightsRequest = d.handleWeightsRequest
	d.P2PNode.OnControlMessage = d.handleControlMessage
	d.P2PNode.OnPeerUpdate = d.handlePeerUpdate

	// Start GossipSub control topic
	if err := d.P2PNode.StartControlPubSub(); err != nil {
		return fmt.Errorf("failed to start PubSub: %w", err)
	}

	// Setup local peer discovery
	if err := d.P2PNode.SetupDiscovery(); err != nil {
		log.Printf("[Daemon] Warning: failed to start discovery: %v", err)
	}

	// Connect to bootstrap node if specified
	if bootstrapAddr != "" {
		targetAddr, err := multiaddrToAddrInfo(bootstrapAddr)
		if err != nil {
			return fmt.Errorf("invalid bootstrap address: %w", err)
		}
		
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := d.P2PNode.Host.Connect(ctx, *targetAddr); err != nil {
			log.Printf("[Daemon] Warning: failed to connect to bootstrap node %s: %v", targetAddr.ID.String(), err)
		} else {
			log.Printf("[Daemon] Connected to bootstrap node %s", targetAddr.ID.String())
			d.P2PNode.KnownPeers[targetAddr.ID] = struct{}{}
		}
	}

	// Start gRPC server in background
	go d.startGRPCServer()

	// Start HTTP server in background
	go d.startHTTPServer()

	// Start orchestrator loop if coordinator
	if d.Role == "coordinator" {
		go d.coordinatorLoop()
	}

	log.Printf("[Daemon] Node %s running as %s on P2P:%d, gRPC:%d, HTTP:%d", 
		d.P2PNode.Host.ID().String(), d.Role, d.P2PPort, d.GRPCPort, d.HTTPPort)

	return nil
}

// P2P Callback handlers

func (d *Daemon) handleWeightsRequest() (int32, []float32) {
	d.StateMu.RLock()
	defer d.StateMu.RUnlock()
	return d.Round, d.Weights
}

func (d *Daemon) handleControlMessage(msg p2p.ControlMessage) {
	if d.Role == "coordinator" {
		return // coordinator dictates states, ignores external control signals
	}

	switch msg.Type {
	case p2p.MsgRoundStart:
		log.Printf("[Daemon] Received RoundStart for Round %d from coordinator %s", msg.Round, msg.Coordinator)
		d.startWorkerRound(msg.Round, msg.Coordinator)
	case p2p.MsgRoundEnd:
		log.Printf("[Daemon] Received RoundEnd for Round %d", msg.Round)
		d.transitionState(StateIdle)
	}
}

func (d *Daemon) handlePeerUpdate(update p2p.PeerUpdate) {
	if d.Role != "coordinator" {
		log.Printf("[Daemon] Worker received direct peer update (ignored)")
		return
	}

	d.StateMu.RLock()
	currentRound := d.Round
	currentState := d.State
	d.StateMu.RUnlock()

	if update.Round != currentRound || currentState != StateAggregating {
		log.Printf("[Daemon] Rejecting update from %s for round %d (current round: %d, state: %s)", 
			update.PeerID, update.Round, currentRound, currentState)
		return
	}

	d.QueueMu.Lock()
	defer d.QueueMu.Unlock()

	// Check if we already have an update from this peer
	for _, u := range d.UpdatesQueue {
		if u.PeerID == update.PeerID {
			log.Printf("[Daemon] Duplicate update from peer %s ignored", update.PeerID)
			return
		}
	}

	d.UpdatesQueue = append(d.UpdatesQueue, aggregation.LocalUpdate{
		PeerID:     update.PeerID,
		NumSamples: update.NumSamples,
		Weights:    update.Weights,
	})

	log.Printf("[Daemon] Received valid update from peer %s (%d total received, min required: %d)", 
		update.PeerID, len(d.UpdatesQueue), d.MinUpdates)
}

// Coordinator specific logic

func (d *Daemon) coordinatorLoop() {
	time.Sleep(5 * time.Second) // wait for peer discovery

	for {
		d.StateMu.RLock()
		currentRound := d.Round
		d.StateMu.RUnlock()

		numPeers := len(d.P2PNode.Host.Peerstore().Peers()) - 1 // exclude self
		if numPeers < d.MinUpdates - 1 {
			log.Printf("[Coordinator] Waiting for enough peers. Have %d, need %d", numPeers, d.MinUpdates - 1)
			d.transitionState(StateIdle)
			time.Sleep(5 * time.Second)
			continue
		}

		log.Printf("[Coordinator] Starting Round %d", currentRound)
		d.QueueMu.Lock()
		d.UpdatesQueue = make([]aggregation.LocalUpdate, 0)
		d.QueueMu.Unlock()

		d.transitionState(StateAggregating)

		// Broadcast round start via GossipSub
		err := d.P2PNode.BroadcastControlMessage(p2p.ControlMessage{
			Type:        p2p.MsgRoundStart,
			Round:       currentRound,
			Coordinator: d.P2PNode.Host.ID().String(),
		})
		if err != nil {
			log.Printf("[Coordinator] Error broadcasting RoundStart: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}

		// Also notify local gRPC client to participate
		d.notifyLocalClientStart(currentRound)

		// Wait for updates (either timeout or all peers submit)
		startWait := time.Now()
		timeout := 60 * time.Second
		for time.Since(startWait) < timeout {
			d.QueueMu.Lock()
			count := len(d.UpdatesQueue)
			d.QueueMu.Unlock()

			// If we got updates from all active peers, we can finish early
			activePeers := len(d.P2PNode.Host.Peerstore().Peers()) - 1
			if count >= activePeers && count >= d.MinUpdates {
				log.Printf("[Coordinator] Collected all %d updates. Proceeding to aggregate.", count)
				break
			}

			time.Sleep(1 * time.Second)
		}

		// Aggregate
		d.aggregateRound()
		time.Sleep(5 * time.Second) // cooling period between rounds
	}
}

func (d *Daemon) aggregateRound() {
	d.QueueMu.Lock()
	updates := make([]aggregation.LocalUpdate, len(d.UpdatesQueue))
	copy(updates, d.UpdatesQueue)
	d.QueueMu.Unlock()

	d.StateMu.Lock()
	defer d.StateMu.Unlock()

	log.Printf("[Coordinator] Aggregating %d updates for Round %d using %s strategy...", 
		len(updates), d.Round, d.AggStrategy)

	if len(updates) < d.MinUpdates {
		log.Printf("[Coordinator] Insufficient updates to aggregate. Skipping round.")
		return
	}

	var agg aggregation.Aggregator
	switch d.AggStrategy {
	case "median":
		agg = &aggregation.CoordinateWiseMedian{}
	case "trimmed_mean":
		agg = &aggregation.TrimmedMean{Beta: 0.2}
	case "cosine":
		agg = &aggregation.CosineAnomalyFilter{Threshold: 0.1}
	default:
		agg = &aggregation.FedAvg{}
	}

	newWeights, err := agg.Aggregate(d.BaseModel, updates)
	if err != nil {
		log.Printf("[Coordinator] Error during aggregation: %v", err)
		return
	}

	// Calculate change metric (L2 norm distance)
	var delta float64
	for i := 0; i < len(newWeights); i++ {
		diff := float64(newWeights[i] - d.BaseModel[i])
		delta += diff * diff
	}
	delta = math.Sqrt(delta)

	log.Printf("[Coordinator] Round %d complete. Model updated. Delta change L2: %f", d.Round, delta)

	// Record metrics
	d.HistoryMu.Lock()
	d.AggHistory = append(d.AggHistory, map[string]interface{}{
		"round":       d.Round,
		"strategy":    d.AggStrategy,
		"num_updates": len(updates),
		"delta_l2":    delta,
		"timestamp":   time.Now().Format(time.RFC3339),
	})
	d.HistoryMu.Unlock()

	// Update weights
	d.Weights = newWeights
	d.BaseModel = newWeights
	d.Round++
	d.LastAggTime = time.Now()

	// Broadcast RoundEnd
	d.P2PNode.BroadcastControlMessage(p2p.ControlMessage{
		Type:        p2p.MsgRoundEnd,
		Round:       d.Round - 1,
		Coordinator: d.P2PNode.Host.ID().String(),
	})
}

// Worker specific logic

func (d *Daemon) startWorkerRound(round int32, coordinatorIDStr string) {
	d.StateMu.Lock()
	d.State = StateSyncing
	d.StateMu.Unlock()

	coordID, err := peer.Decode(coordinatorIDStr)
	if err != nil {
		log.Printf("[Worker] Invalid coordinator peer ID: %v", err)
		d.transitionState(StateIdle)
		return
	}

	// 1. Fetch latest model weights from coordinator
	log.Printf("[Worker] Downloading global weights for Round %d from %s...", round, coordinatorIDStr)
	netRound, globalWeights, err := d.P2PNode.RequestWeights(coordID)
	if err != nil {
		log.Printf("[Worker] Failed to download weights: %v", err)
		d.transitionState(StateIdle)
		return
	}

	d.StateMu.Lock()
	d.Round = netRound
	d.Weights = globalWeights
	d.BaseModel = globalWeights
	d.State = StateLocalTraining
	d.StateMu.Unlock()

	log.Printf("[Worker] Global weights synced. Ready for local training.")

	// 2. Notify local gRPC client to train
	d.notifyLocalClientStart(round)
}

// State Machine transitions

func (d *Daemon) transitionState(s DaemonState) {
	d.StateMu.Lock()
	defer d.StateMu.Unlock()
	d.State = s
}

// gRPC Server Implementation (MLServiceServer)

func (d *Daemon) startGRPCServer() {
	lis, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", d.GRPCPort))
	if err != nil {
		log.Fatalf("failed to listen for gRPC: %v", err)
	}

	s := grpc.NewServer()
	grpc_pb.RegisterMLServiceServer(s, d)

	log.Printf("[gRPC] Server listening on localhost:%d", d.GRPCPort)
	if err := s.Serve(lis); err != nil {
		log.Printf("[gRPC] Server exited: %v", err)
	}
}

func (d *Daemon) GetModelWeights(ctx context.Context, req *grpc_pb.GetWeightsRequest) (*grpc_pb.GetWeightsResponse, error) {
	d.StateMu.RLock()
	defer d.StateMu.RUnlock()

	return &grpc_pb.GetWeightsResponse{
		Round:   d.Round,
		Weights: d.Weights,
	}, nil
}

func (d *Daemon) SubmitLocalUpdate(ctx context.Context, req *grpc_pb.SubmitUpdateRequest) (*grpc_pb.SubmitUpdateResponse, error) {
	d.StateMu.Lock()
	defer d.StateMu.Unlock()

	if req.Round != d.Round {
		return &grpc_pb.SubmitUpdateResponse{
			Accepted: false,
			Message:  fmt.Sprintf("Round mismatch: submitted %d, current daemon round is %d", req.Round, d.Round),
		}, nil
	}

	log.Printf("[gRPC] Client submitted update for Round %d with %d samples", req.Round, req.NumSamples)

	// Save the update locally first
	d.Weights = req.Weights

	// If coordinator, add directly to our local updates queue
	if d.Role == "coordinator" {
		d.QueueMu.Lock()
		d.UpdatesQueue = append(d.UpdatesQueue, aggregation.LocalUpdate{
			PeerID:     "local_client",
			NumSamples: req.NumSamples,
			Weights:    req.Weights,
		})
		d.QueueMu.Unlock()
		log.Printf("[Daemon] Added coordinator local client update directly to aggregation queue")
	} else {
		// If worker, push update directly to the coordinator peer via P2P stream
		// Find coordinator peer ID from GossipSub connections or active peers
		var coordinatorID peer.ID
		found := false
		for _, id := range d.P2PNode.Host.Peerstore().Peers() {
			if id == d.P2PNode.Host.ID() {
				continue
			}
			// In our MDNS/single coordinator topology, the first other peer is usually the coordinator.
			// In production, we'd store the round's coordinator ID from the MsgRoundStart control packet.
			coordinatorID = id
			found = true
			break
		}

		if !found {
			return &grpc_pb.SubmitUpdateResponse{
				Accepted: false,
				Message:  "No coordinator found on the P2P network to submit update to.",
			}, nil
		}

		log.Printf("[Worker] Sending local update to coordinator %s...", coordinatorID.String())
		go func(coordID peer.ID, round int32, samples int64, weights []float32) {
			err := d.P2PNode.SendUpdate(coordID, p2p.PeerUpdate{
				PeerID:     d.P2PNode.Host.ID().String(),
				Round:      round,
				NumSamples: samples,
				Weights:    weights,
			})
			if err != nil {
				log.Printf("[Worker] Error sending update to coordinator: %v", err)
			} else {
				log.Printf("[Worker] Successfully uploaded local update to coordinator")
			}
		}(coordinatorID, req.Round, req.NumSamples, req.Weights)
	}

	d.State = StateIdle
	return &grpc_pb.SubmitUpdateResponse{
		Accepted: true,
		Message:  "Update accepted and queued for aggregation",
	}, nil
}

func (d *Daemon) StreamEvents(req *grpc_pb.StreamEventsRequest, stream grpc_pb.MLService_StreamEventsServer) error {
	clientId := req.ClientId
	eventChan := make(chan *grpc_pb.Event, 10)

	d.ChansMu.Lock()
	d.EventChans[clientId] = eventChan
	d.ClientConnected = true
	d.ChansMu.Unlock()

	log.Printf("[gRPC] Local ML client '%s' registered for event stream", clientId)

	defer func() {
		d.ChansMu.Lock()
		delete(d.EventChans, clientId)
		if len(d.EventChans) == 0 {
			d.ClientConnected = false
		}
		d.ChansMu.Unlock()
		log.Printf("[gRPC] Local ML client '%s' disconnected from stream", clientId)
	}()

	// Send initial event
	d.StateMu.RLock()
	currentRound := d.Round
	currentState := d.State
	d.StateMu.RUnlock()

	if currentState == StateLocalTraining {
		initialEvent := &grpc_pb.Event{
			Type:    grpc_pb.Event_ROUND_START,
			Round:   currentRound,
			Message: "Start training initial state",
		}
		if err := stream.Send(initialEvent); err != nil {
			return err
		}
	}

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case event := <-eventChan:
			if err := stream.Send(event); err != nil {
				return err
			}
		}
	}
}

func (d *Daemon) notifyLocalClientStart(round int32) {
	d.ChansMu.RLock()
	defer d.ChansMu.RUnlock()

	event := &grpc_pb.Event{
		Type:    grpc_pb.Event_ROUND_START,
		Round:   round,
		Message: fmt.Sprintf("Round %d training start", round),
	}

	for _, ch := range d.EventChans {
		select {
		case ch <- event:
		default:
			log.Printf("[Daemon] Warning: Event channel full, dropping event for client")
		}
	}
}

// HTTP REST API Implementation

func (d *Daemon) startHTTPServer() {
	http.HandleFunc("/health", d.handleHTTPHealth)
	http.HandleFunc("/status", d.handleHTTPStatus)

	log.Printf("[HTTP] Monitoring REST API running on localhost:%d", d.HTTPPort)
	if err := http.ListenAndServe(fmt.Sprintf("127.0.0.1:%d", d.HTTPPort), nil); err != nil {
		log.Printf("[HTTP] Server exited: %v", err)
	}
}

func (d *Daemon) handleHTTPHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func (d *Daemon) handleHTTPStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	d.StateMu.RLock()
	state := d.State
	round := d.Round
	d.StateMu.RUnlock()

	d.HistoryMu.RLock()
	history := make([]map[string]interface{}, len(d.AggHistory))
	copy(history, d.AggHistory)
	d.HistoryMu.RUnlock()

	var peers []string
	if d.P2PNode != nil {
		for _, id := range d.P2PNode.Host.Peerstore().Peers() {
			peers = append(peers, id.String())
		}
	}

	statusMap := map[string]interface{}{
		"peer_id":              d.P2PNode.Host.ID().String(),
		"role":                 d.Role,
		"state":                state,
		"round":                round,
		"p2p_peers_connected":  len(peers) - 1, // minus self
		"grpc_client_attached": d.ClientConnected,
		"aggregation_strategy": d.AggStrategy,
		"uptime_seconds":       time.Since(d.StartTime).Seconds(),
		"aggregation_history":  history,
	}

	json.NewEncoder(w).Encode(statusMap)
}

// Helper utilities

func multiaddrToAddrInfo(addrStr string) (*peer.AddrInfo, error) {
	ma, err := multiaddr.NewMultiaddr(addrStr)
	if err != nil {
		return nil, err
	}
	return peer.AddrInfoFromP2pAddr(ma)
}
