package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/debaditya-das/p2p-fl/pkg/node"
)

func main() {
	role := flag.String("role", "worker", "Role of the node: 'coordinator' or 'worker'")
	p2pPort := flag.Int("p2p-port", 6001, "Port for P2P communication")
	grpcPort := flag.Int("grpc-port", 50051, "Port for gRPC service")
	httpPort := flag.Int("http-port", 8080, "Port for HTTP REST status monitoring")
	strategy := flag.String("strategy", "fedavg", "Aggregation strategy: 'fedavg', 'median', 'trimmed_mean', 'cosine'")
	minUpdates := flag.Int("min-updates", 2, "Minimum peer updates required before performing aggregation")
	bootstrap := flag.String("bootstrap", "", "Multiaddress of the bootstrap peer (optional)")
	modelSize := flag.Int("model-size", 10, "Size of the model parameter vector to train")

	flag.Parse()

	// Initialize dummy weights (e.g. all 0.5)
	initialWeights := make([]float32, *modelSize)
	for i := range initialWeights {
		initialWeights[i] = 0.5
	}

	d := node.NewDaemon(*role, *p2pPort, *grpcPort, *httpPort, *strategy, *minUpdates, initialWeights)
	
	log.Printf("[Main] Initializing Daemon as %s...", *role)
	if err := d.Start(*bootstrap); err != nil {
		log.Fatalf("[Main] Fatal error starting daemon: %v", err)
	}

	// Wait for termination signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigChan

	log.Printf("[Main] Received signal %v. Cleaning up...", sig)
	if d.P2PNode != nil {
		d.P2PNode.Close()
	}
	log.Printf("[Main] Daemon stopped successfully.")
}
