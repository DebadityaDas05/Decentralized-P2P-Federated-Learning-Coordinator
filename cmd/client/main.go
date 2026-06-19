package main

import (
	"context"
	"flag"
	"io"
	"log"
	"math/rand"
	"time"

	grpc_pb "github.com/debaditya-das/p2p-fl/pkg/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	grpcAddr := flag.String("grpc-addr", "127.0.0.1:50051", "Address of the local Go daemon's gRPC server")
	clientID := flag.String("client-id", "client-1", "Unique identifier for this training client")
	isMalicious := flag.Bool("malicious", false, "Simulate a malicious node that sends poisoned updates")
	learningRate := flag.Float64("lr", 0.1, "Simulated learning rate")

	flag.Parse()

	log.Printf("[Client:%s] Connecting to daemon at %s...", *clientID, *grpcAddr)
	conn, err := grpc.Dial(*grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[Client] Dial failed: %v", err)
	}
	defer conn.Close()

	client := grpc_pb.NewMLServiceClient(conn)

	// Target model weights we want the simulation to converge to (representing the underlying dataset truth)
	targetWeights := []float32{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0}

	// 1. Register for events stream
	stream, err := client.StreamEvents(context.Background(), &grpc_pb.StreamEventsRequest{ClientId: *clientID})
	if err != nil {
		log.Fatalf("[Client] Failed to open event stream: %v", err)
	}

	log.Printf("[Client:%s] Successfully connected. Waiting for training events...", *clientID)

	for {
		event, err := stream.Recv()
		if err == io.EOF {
			log.Printf("[Client:%s] Event stream closed by daemon", *clientID)
			break
		}
		if err != nil {
			log.Fatalf("[Client:%s] Error receiving event: %v", *clientID, err)
		}

		if event.Type == grpc_pb.Event_ROUND_START {
			log.Printf("[Client:%s] RoundStart received for Round %d. Starting training...", *clientID, event.Round)

			// Get the base model weights
			resp, err := client.GetModelWeights(context.Background(), &grpc_pb.GetWeightsRequest{ClientId: *clientID})
			if err != nil {
				log.Printf("[Client:%s] Error getting weights: %v", *clientID, err)
				continue
			}

			// Perform simulated training
			localWeights := make([]float32, len(resp.Weights))
			if *isMalicious {
				// Poisoning attack: write random large values or complete garbage
				for i := range localWeights {
					localWeights[i] = (rand.Float32() - 0.5) * 200.0 // extreme range [-100, 100]
				}
				log.Printf("[Client:%s] [MALICIOUS] Generated poisoned weights: %v", *clientID, localWeights[:3])
			} else {
				// Honest update: take a gradient step towards the target weights, plus small noise
				for i := range localWeights {
					diff := targetWeights[i%len(targetWeights)] - resp.Weights[i]
					noise := (rand.Float32() - 0.5) * 0.05
					localWeights[i] = resp.Weights[i] + float32(float64(diff)**learningRate) + noise
				}
				log.Printf("[Client:%s] Trained locally: %v -> %v", *clientID, resp.Weights[:3], localWeights[:3])
			}

			// Add a short delay to simulate training time (e.g. 1-2 seconds)
			time.Sleep(time.Duration(1000+rand.Intn(1000)) * time.Millisecond)

			// Submit update
			submitResp, err := client.SubmitLocalUpdate(context.Background(), &grpc_pb.SubmitUpdateRequest{
				ClientId:   *clientID,
				Round:      resp.Round,
				Weights:    localWeights,
				NumSamples: 100, // typical training subset size
			})
			if err != nil {
				log.Printf("[Client:%s] Error submitting update: %v", *clientID, err)
				continue
			}

			if submitResp.Accepted {
				log.Printf("[Client:%s] Update submitted successfully: %s", *clientID, submitResp.Message)
			} else {
				log.Printf("[Client:%s] Update rejected: %s", *clientID, submitResp.Message)
			}
		}
	}
}
