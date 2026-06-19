import grpc
import time
import argparse
import random
import sys
import os

# We will generate python files in the same directory, import them
try:
    import coordinator_pb2
    import coordinator_pb2_grpc
except ImportError:
    # If not compiled yet, print warning
    pass

import torch
import torch.nn as nn
import torch.optim as optim

class SimpleModel(nn.Module):
    """
    A simple linear model in PyTorch matching the 10-parameter vector
    of the Go P2P FL Coordinator.
    """
    def __init__(self):
        super(SimpleModel, self).__init__()
        self.fc = nn.Linear(9, 1, bias=True) // 9 weights + 1 bias = 10 params
        
    def forward(self, x):
        return self.fc(x)

    def get_weights(self):
        # Flatten weights and bias to a single list of floats
        with torch.no_grad():
            w = self.fc.weight.data.view(-1).cpu().numpy().tolist()
            b = self.fc.bias.data.view(-1).cpu().numpy().tolist()
            return w + b

    def set_weights(self, weights_list):
        # Reconstruct weights and bias from a flat list
        with torch.no_grad():
            w_size = self.fc.weight.data.numel()
            w = torch.tensor(weights_list[:w_size]).view(self.fc.weight.shape)
            b = torch.tensor(weights_list[w_size:]).view(self.fc.bias.shape)
            self.fc.weight.copy_(w)
            self.fc.bias.copy_(b)

def train_local(model, epochs=5, lr=0.01):
    """
    Train model on synthetic local dataset representing a target relationship:
    y = sum(x) + noise
    """
    criterion = nn.MSELoss()
    optimizer = optim.SGD(model.parameters(), lr=lr)
    
    # Generate local synthetic training data
    # Worker nodes might have slightly different local distributions
    x_train = torch.randn(100, 9)
    # Underlying true parameters: weights=1.0, bias=1.0
    y_true = x_train.sum(dim=1, keepdim=True) + 1.0 
    y_train = y_true + torch.randn(100, 1) * 0.1 // add label noise
    
    model.train()
    for epoch in range(epochs):
        optimizer.zero_grad()
        outputs = model(x_train)
        loss = criterion(outputs, y_train)
        loss.backward()
        optimizer.step()
    
    return len(x_train), loss.item()

def run(grpc_addr, client_id, is_malicious):
    print(f"Connecting to Go P2P Daemon gRPC server at {grpc_addr}...")
    channel = grpc.insecure_channel(grpc_addr)
    client = coordinator_pb2_grpc.MLServiceStub(channel)
    
    model = SimpleModel()
    
    # Register for round events stream
    try:
        events = client.StreamEvents(coordinator_pb2.StreamEventsRequest(client_id=client_id))
        print("Subscribed to daemon training events. Waiting for ROUND_START...")
        
        for event in events:
            if event.type == coordinator_pb2.Event.ROUND_START:
                print(f"\n[Round {event.round}] Received ROUND_START signal.")
                
                # Fetch latest global model weights
                weights_resp = client.GetModelWeights(coordinator_pb2.GetWeightsRequest(client_id=client_id))
                print(f"[Round {event.round}] Downloaded global model weights.")
                
                # Load weights into PyTorch model
                model.set_weights(weights_resp.weights)
                
                if is_malicious:
                    # Byzantine Attack: submit poisoned weights
                    poisoned_weights = [random.uniform(-100.0, 100.0) for _ in range(10)]
                    print(f"[Round {event.round}] [ATTACKER] Poisoning weights with large values...")
                    submit_weights = poisoned_weights
                    num_samples = 100
                else:
                    # Train model locally
                    print(f"[Round {event.round}] Training local PyTorch model...")
                    num_samples, final_loss = train_local(model, epochs=5)
                    print(f"[Round {event.round}] Local training complete. Final loss: {final_loss:.4f}")
                    submit_weights = model.get_weights()
                
                # Submit updates back to Go coordinator
                submit_resp = client.SubmitLocalUpdate(coordinator_pb2.SubmitUpdateRequest(
                    client_id=client_id,
                    round=event.round,
                    weights=submit_weights,
                    num_samples=num_samples
                ))
                
                if submit_resp.accepted:
                    print(f"[Round {event.round}] Update accepted: {submit_resp.message}")
                else:
                    print(f"[Round {event.round}] Update rejected: {submit_resp.message}")
                    
    except grpc.RpcError as e:
        print(f"gRPC connection error: {e}")
    except Exception as e:
        print(f"Trainer exception: {e}")
        
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P2P FL Local ML Trainer (PyTorch)")
    parser.add_argument("--grpc-addr", default="127.0.0.1:50051", help="gRPC address of the local Go daemon")
    parser.add_argument("--client-id", default="pytorch-client-1", help="ID of this client")
    parser.add_argument("--malicious", action="store_true", help="Simulate a model poisoning attack")
    args = parser.parse_args()
    
    # Check if grpc code is compiled
    if 'coordinator_pb2_grpc' not in sys.modules:
        print("Error: coordinator_pb2_grpc not found.")
        print("Please compile proto file in python first using:")
        print("  python -m grpc_tools.protoc -Iproto --python_out=cmd/client --grpc_python_out=cmd/client proto/coordinator.proto")
        sys.exit(1)
        
    run(args.grpc_addr, args.client_id, args.malicious)
