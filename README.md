# Decentralized, P2P Federated Learning Coordinator (Go Microservice)

This repository contains a **Decentralized, Peer-to-Peer (P2P) Federated Learning Coordinator** implemented in Go. It coordinates model training across edge nodes without exposing local user data to any central server. Designed as a production-grade microservice, it features secure and robust Byzantine weight aggregation (anti-poisoning defenses), peer discovery via mDNS, GossipSub control signaling, direct P2P data streams, and local gRPC/REST APIs.

This project was built to showcase advanced systems design, networking, and security concepts.

---

## 🏗️ Architecture Design

On each device, the system is split into two co-located microservices:
1. **P2P FL Coordinator (Go Daemon)**: Handles decentralized networking, NAT traversal, round state machine consensus, and weight aggregation.
2. **ML Trainer (Python/PyTorch or Client)**: Executes local gradient steps/training and communicates with the Go Daemon via gRPC.

```
                  +----------------------------------------------+
                  |                 Edge Node                    |
                  |                                              |
                  |  +-------------------+  gRPC  +-----------+  |
                  |  |  Local ML Trainer |<------>| Go Daemon |  |
                  |  |  (Python/PyTorch) |        | (P2P FL)  |  |
                  |  +-------------------+        +-----+-----+  |
                  |                                     |        |
                  +-------------------------------------|--------+
                                                        |
                                                        | P2P Network (libp2p)
                                                        v
                                             +----------------------+
                                             |  Other Edge Peers    |
                                             +----------------------+
```

### Protocol Specifications
- **GossipSub (`p2p-fl-control`)**: Control channel broadcasting round start and end signals (e.g. `ROUND_START`, `ROUND_END`).
- **Direct P2P Stream (`/p2p-fl/weights/1.0.0`)**: Used by workers to request and download the latest global model weights from the current round coordinator.
- **Direct P2P Stream (`/p2p-fl/update/1.0.0`)**: Used by workers to push local trained weight updates to the coordinator.
- **gRPC API (`localhost:50051`)**: Used by local ML trainers to fetch current weights and submit trained results.
- **HTTP REST API (`localhost:8080`)**: Exposes json metrics (`/status`) and health checks (`/health`) for observability.

---

## 🛡️ Byzantine-Robust Aggregation (Poisoning Defense)

Standard federated learning (using Federated Averaging or `FedAvg`) is vulnerable to **model poisoning attacks**, where a malicious peer submits random or intentionally inverted weights to destroy model convergence.

To protect the global model, this microservice implements three Byzantine-robust aggregation algorithms:

### 1. Coordinate-Wise Median
Instead of averaging, the coordinator takes the median value at each weight index across all updates:
$$\text{GlobalWeights}[i] = \text{median}(\{W^1[i], W^2[i], \dots, W^N[i]\})$$
*Why it works:* A single malicious node submitting extreme weights (e.g., $100,000$) will simply occupy the far end of the sorted array and won't affect the median, neutralizing the attack.

### 2. Coordinate-Wise Trimmed Mean
Trims a specified percentage $\beta$ of the largest and smallest values for each coordinate, and averages the remaining:
$$\text{GlobalWeights}[i] = \text{mean}(\text{trimmed}(\{W^1[i], \dots, W^N[i]\}, \beta))$$

### 3. Cosine Anomaly Filter
Calculates the update delta vector for each peer: $\Delta W^p = W^p - W^{\text{base}}$. It computes the robust consensus direction using the coordinate-wise median of deltas $\Delta W^{\text{ref}}$ and calculates the cosine similarity for each peer:
$$\cos(\theta_p) = \frac{\Delta W^p \cdot \Delta W^{\text{ref}}}{\|\Delta W^p\| \|\Delta W^{\text{ref}}\|}$$
If a peer's cosine similarity falls below a configured threshold (e.g. $< 0.1$), it is flagged as malicious/anomalous (opposite update direction) and rejected before applying FedAvg on honest nodes.

---

## 🚀 Quickstart & Simulation

A complete local multi-process simulation is provided to showcase the P2P networking and poisoning defense.

### 1. Prerequisites
- Go 1.22+
- PowerShell (Windows)

### 2. Running the Simulation
The simulation spins up a 3-node network:
- **Node A (honest coordinator)**
- **Node B (honest worker)**
- **Node C (malicious worker executing poisoning attacks)**

To run with **Coordinate-Wise Median** defense (model **converges** despite the poisoner):
```powershell
powershell -ExecutionPolicy Bypass -File .\run_simulation.ps1 -Strategy median
```

To run with standard **FedAvg** (model **fails to converge** because the poisoner skews the average):
```powershell
powershell -ExecutionPolicy Bypass -File .\run_simulation.ps1 -Strategy fedavg
```

### 3. Observing Node Status
While the simulation is running, query the Coordinator's REST API:
```bash
curl http://localhost:8080/status
```
Example JSON Response:
```json
{
  "peer_id": "12D3KooWG...",
  "role": "coordinator",
  "state": "Aggregating",
  "round": 3,
  "p2p_peers_connected": 2,
  "grpc_client_attached": true,
  "aggregation_strategy": "median",
  "uptime_seconds": 23.4,
  "aggregation_history": [
    {
      "round": 0,
      "strategy": "median",
      "num_updates": 3,
      "delta_l2": 0.28
    }
  ]
}
```

---

## 💻 React UI Dashboard

A responsive React + Vite + TypeScript dashboard is included under `dashboard/` to visualize the P2P learning process in real-time.

### Features:
1. **Live Network Topology**: Visualizes the coordinator, honest worker nodes, the active poisoner, and local gRPC trainers in an animated SVG graph.
2. **State & Uptime Tracking**: Highlights the state of the Go microservice (Idle, Syncing, Training, Aggregating) using micro-animations.
3. **Convergence Chart**: Plots the model update distance (L2 norm delta) over rounds to demonstrate real learning and convergence.
4. **Aggregation History Log**: Lists the history of completed rounds, strategy used, and updates successfully filtered.

### Running manually:
If you want to run the dashboard manually outside the automatic simulation script:
```bash
cd dashboard
npm install
npm run dev
```
Open your browser and navigate to `http://localhost:5173`.

---

## 🧪 Running Unit Tests

Run the mathematical tests verifying the robust aggregation and anti-poisoning defenses:
```bash
go test ./pkg/aggregation/... -v
```

---

## 📂 Project Structure

```
├── cmd/
│   ├── daemon/               # Go microservice main entry point
│   └── client/               # ML Client simulators (Go & PyTorch)
├── pkg/
│   ├── aggregation/          # Byzantine defenses (Median, Cosine Filter)
│   ├── grpc/                 # Protobuf definitions & generated gRPC code
│   ├── node/                 # Daemon orchestrator & REST API endpoints
│   └── p2p/                  # libp2p networking, GossipSub, & binary streams
├── proto/                    # Protobuf service specifications
└── run_simulation.ps1        # Orchestrator for local multi-node run
```
