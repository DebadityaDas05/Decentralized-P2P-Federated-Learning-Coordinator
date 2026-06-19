# Decentralized, P2P Federated Learning Coordinator Simulation Orchestrator
# This script spins up a 3-node P2P Federated Learning network:
# - Node 1: Coordinator (Honest)
# - Node 2: Worker A (Honest)
# - Node 3: Worker B (Malicious Poisoner)

param (
    [string]$Strategy = "median", # fedavg, median, trimmed_mean, cosine
    [int]$Rounds = 5
)

Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "     Decentralized P2P Federated Learning Coordinator - Simulation    " -ForegroundColor Cyan
Write-Host "======================================================================" -ForegroundColor Cyan
Write-Host "Strategy selected: $Strategy" -ForegroundColor Yellow
Write-Host "This simulation runs:"
Write-Host "  1. Three local Go Coordinator/Worker Microservices (Daemon processes)"
Write-Host "  2. Two honest Local ML Client Simulators (converging to target weights)"
Write-Host "  3. One active Malicious ML Client Simulator (poisoning model weights)"
Write-Host ""
Write-Host "If running with 'median' or 'cosine', the model will converge successfully."
Write-Host "If running with 'fedavg', the poisoning attack will skew the global model."
Write-Host "======================================================================"

# 1. Kill any existing instances
Write-Host "[Simulation] Cleaning up any old daemon/client processes..." -ForegroundColor Gray
Stop-Process -Name "daemon" -ErrorAction SilentlyContinue
Stop-Process -Name "client" -ErrorAction SilentlyContinue
Start-Sleep -Seconds 2

# 2. Build executables if not present
if (!(Test-Path "daemon.exe") -or !(Test-Path "client.exe")) {
    Write-Host "[Simulation] Building executables..." -ForegroundColor Yellow
    go build -o daemon.exe ./cmd/daemon/main.go
    go build -o client.exe ./cmd/client/main.go
}

# 3. Spin up Go Daemons
Write-Host "[Simulation] Launching Daemons..." -ForegroundColor Yellow

# Start Coordinator (Node 1)
$CoordJob = Start-Process -FilePath ".\daemon.exe" -ArgumentList "-role coordinator -p2p-port 6001 -grpc-port 50051 -http-port 8080 -strategy $Strategy -min-updates 3 -model-size 10" -NoNewWindow -RedirectStandardOutput "coordinator.log" -RedirectStandardError "coordinator_err.log" -PassThru
Write-Host " -> Coordinator started (P2P: 6001, gRPC: 50051, HTTP: 8080)" -ForegroundColor Green

# Wait for Coordinator status API to be available and retrieve its Peer ID
Write-Host "[Simulation] Retrieving Coordinator Peer ID..." -ForegroundColor Gray
$CoordPeerID = $null
for ($i = 0; $i -lt 10; $i++) {
    Start-Sleep -Seconds 1
    $Response = Invoke-RestMethod -Uri "http://localhost:8080/status" -ErrorAction SilentlyContinue
    if ($Response -and $Response.peer_id) {
        $CoordPeerID = $Response.peer_id
        break
    }
}

$BootstrapArg = ""
if ($CoordPeerID) {
    Write-Host " -> Coordinator Peer ID resolved: $CoordPeerID" -ForegroundColor Gray
    $BootstrapArg = "-bootstrap /ip4/127.0.0.1/tcp/6001/p2p/$CoordPeerID"
} else {
    Write-Host " -> Warning: Could not resolve Coordinator Peer ID. Falling back to pure mDNS discovery." -ForegroundColor Yellow
}

# NOTE: The 'mdns: Failed to set multicast interface: setsockopt' warnings printed by libp2p 
# on Windows are benign. They occur because Windows loopback/virtual interfaces do not support 
# multicast groups. The nodes will still connect successfully using our explicit bootstrap addresses.

# Start Worker 1 (Node 2)
$Worker1Job = Start-Process -FilePath ".\daemon.exe" -ArgumentList "-role worker -p2p-port 6002 -grpc-port 50052 -http-port 8081 -model-size 10 $BootstrapArg" -NoNewWindow -RedirectStandardOutput "worker1.log" -RedirectStandardError "worker1_err.log" -PassThru
Write-Host " -> Worker 1 started (P2P: 6002, gRPC: 50052, HTTP: 8081)" -ForegroundColor Green

# Start Worker 2 (Node 3 - Malicious)
$Worker2Job = Start-Process -FilePath ".\daemon.exe" -ArgumentList "-role worker -p2p-port 6003 -grpc-port 50053 -http-port 8082 -model-size 10 $BootstrapArg" -NoNewWindow -RedirectStandardOutput "worker2.log" -RedirectStandardError "worker2_err.log" -PassThru
Write-Host " -> Worker 2 started (P2P: 6003, gRPC: 50053, HTTP: 8082)" -ForegroundColor Green

# Start UI Dashboard Dev Server
Write-Host "[Simulation] Starting React UI Dashboard dev server..." -ForegroundColor Yellow
$DashJob = Start-Process -FilePath "npm.cmd" -ArgumentList "run dev" -WorkingDirectory ".\dashboard" -NoNewWindow -RedirectStandardOutput "dashboard.log" -RedirectStandardError "dashboard_err.log" -PassThru
Write-Host " -> React Dashboard started (HTTP: 5173)" -ForegroundColor Green

# Open dashboard in default browser
Start-Sleep -Seconds 1
Start-Process "http://localhost:5173"

Write-Host "[Simulation] Waiting for P2P Nodes to establish connections..." -ForegroundColor Gray
Start-Sleep -Seconds 4

# 4. Spin up Local ML Client Simulators
Write-Host "[Simulation] Launching ML Clients..." -ForegroundColor Yellow

# Client 1: Honest - connects to Coordinator Daemon
$Client1Job = Start-Process -FilePath ".\client.exe" -ArgumentList "-grpc-addr 127.0.0.1:50051 -client-id honest-coord-client -lr 0.2" -NoNewWindow -RedirectStandardOutput "client1.log" -RedirectStandardError "client1_err.log" -PassThru
Write-Host " -> Honest Client 1 connected to Coordinator" -ForegroundColor Green

# Client 2: Honest - connects to Worker 1 Daemon
$Client2Job = Start-Process -FilePath ".\client.exe" -ArgumentList "-grpc-addr 127.0.0.1:50052 -client-id honest-worker-client -lr 0.2" -NoNewWindow -RedirectStandardOutput "client2.log" -RedirectStandardError "client2_err.log" -PassThru
Write-Host " -> Honest Client 2 connected to Worker 1" -ForegroundColor Green

# Client 3: Malicious - connects to Worker 2 Daemon
$Client3Job = Start-Process -FilePath ".\client.exe" -ArgumentList "-grpc-addr 127.0.0.1:50053 -client-id malicious-poisoner-client -malicious" -NoNewWindow -RedirectStandardOutput "client3.log" -RedirectStandardError "client3_err.log" -PassThru
Write-Host " -> Malicious Client 3 connected to Worker 2 [ACTIVE POISONER]" -ForegroundColor Red

# 5. Monitor progress
Write-Host ""
Write-Host "[Simulation] Simulation running. Querying Coordinator metrics REST API..." -ForegroundColor Yellow
Write-Host "Target Weights: [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]" -ForegroundColor Cyan
Write-Host "Press Ctrl+C to terminate the simulation." -ForegroundColor Gray
Write-Host "----------------------------------------------------------------------"

try {
    while ($true) {
        $Response = Invoke-RestMethod -Uri "http://localhost:8080/status" -ErrorAction SilentlyContinue
        if ($Response) {
            $Round = $Response.round
            $Peers = $Response.p2p_peers_connected
            $State = $Response.state
            $History = $Response.aggregation_history

            Write-Host "[Status] State: $State | Round: $Round | Connected P2P Peers: $Peers" -ForegroundColor Cyan
            
            if ($History -and $History.Count -gt 0) {
                $Latest = $History[-1]
                $L2Delta = $Latest.delta_l2
                Write-Host "         Latest Aggregation: Round $($Latest.round) | Strategy: $($Latest.strategy) | Updates: $($Latest.num_updates) | Model Delta: $L2Delta" -ForegroundColor Gray
            }
            
            if ($Round -ge $Rounds) {
                Write-Host ""
                Write-Host "[Simulation] Completed requested $Rounds rounds." -ForegroundColor Green
                break
            }
        } else {
            Write-Host "[Status] Coordinator HTTP API is not responding yet..." -ForegroundColor Red
        }
        Start-Sleep -Seconds 4
    }
}
finally {
    Write-Host ""
    Write-Host "[Simulation] Stopping all microservices, UI dashboard, and clients..." -ForegroundColor Yellow
    if ($DashJob) { Stop-Process -Id $DashJob.Id -Force -ErrorAction SilentlyContinue }
    Stop-Process -Id $CoordJob.Id -Force -ErrorAction SilentlyContinue
    Stop-Process -Id $Worker1Job.Id -Force -ErrorAction SilentlyContinue
    Stop-Process -Id $Worker2Job.Id -Force -ErrorAction SilentlyContinue
    Stop-Process -Id $Client1Job.Id -Force -ErrorAction SilentlyContinue
    Stop-Process -Id $Client2Job.Id -Force -ErrorAction SilentlyContinue
    Stop-Process -Id $Client3Job.Id -Force -ErrorAction SilentlyContinue
    Write-Host "[Simulation] All processes terminated." -ForegroundColor Green
}
