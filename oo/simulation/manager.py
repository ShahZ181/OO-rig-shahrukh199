# manager.py - FINAL FIX: Correct status message handling
import subprocess
import yaml
import zmq
import time
import threading
import os
import shlex
import json
import sys
from typing import Dict, List, Any

print("[Manager] Starting smart pipeline manager...")

# Load configurations
try:
    CFG = yaml.safe_load(open("manager.yaml"))
    PIPELINES = yaml.safe_load(open("pipeline.yaml"))
    print(f"[Manager] Loaded {len(CFG['workers'])} workers")
    print(f"[Manager] Loaded {len(PIPELINES['pipelines'])} pipelines")
except Exception as e:
    print(f"[Manager] ERROR: Failed to load config files: {e}")
    sys.exit(1)

CTX = zmq.Context.instance()

class PipelineRouter:
    """Smart router that handles automatic message routing based on pipeline config"""
    
    def __init__(self):
        self.pipelines = PIPELINES["pipelines"]
        self.active_flows = {}  # Track message flows
        self.known_workers = set(CFG["workers"].keys())  # Track valid worker IDs
        self.known_clients = {"ue_client", "test_client"}  # Known client IDs
        
        print(f"[Router] Initialized with pipelines: {list(self.pipelines.keys())}")
        print(f"[Router] Known workers: {self.known_workers}")
        print(f"[Router] Known clients: {self.known_clients}")
        
    def is_client(self, sender_id: str) -> bool:
        """Check if sender is a client (UE5, test client) vs worker"""
        return sender_id in self.known_clients or sender_id.endswith("_client")
    
    def is_worker(self, sender_id: str) -> bool:
        """Check if sender is a known worker"""
        return sender_id in self.known_workers
        
    def get_next_worker(self, pipeline_name: str, current_worker: str) -> str:
        """Get next worker in pipeline flow"""
        try:
            pipeline = self.pipelines.get(pipeline_name, {})
            flow = pipeline.get("flow", [])
            
            if isinstance(flow, list):
                # Simple linear flow
                try:
                    current_idx = flow.index(current_worker)
                    if current_idx + 1 < len(flow):
                        next_worker = flow[current_idx + 1]
                        print(f"[Router] {current_worker} -> {next_worker}")
                        return next_worker
                except ValueError:
                    print(f"[Router] Worker {current_worker} not found in flow")
            
            # If we reach here, send to UE5 (end of pipeline)
            print(f"[Router] {current_worker} -> ue5 (end of pipeline)")
            return "ue5"
            
        except Exception as e:
            print(f"[Router] Error routing from {current_worker}: {e}")
            return "ue5"  # Default to UE5 on error
    
    def get_trigger_worker(self, pipeline_name: str, message_type: str) -> str:
        """Get starting worker for a message type"""
        try:
            pipeline = self.pipelines.get(pipeline_name, {})
            triggers = pipeline.get("triggers", {})
            start_worker = triggers.get(message_type, "llm_generator")  # Default to LLM
            print(f"[Router] Trigger '{message_type}' -> {start_worker}")
            return start_worker
        except Exception as e:
            print(f"[Router] Error finding trigger for {message_type}: {e}")
            return "llm_generator"

# Initialize pipeline router
router_logic = PipelineRouter()

# Track connected workers
connected_workers = set()

def update_worker_status(worker_id: str, status: str):
    """Update worker connection status"""
    global connected_workers
    if status == "ready":
        connected_workers.add(worker_id)
        print(f"[Manager] ✓ Worker {worker_id} connected and ready")
    elif status == "disconnected":
        connected_workers.discard(worker_id)
        print(f"[Manager] ✗ Worker {worker_id} disconnected")
    
    print(f"[Manager] Status: {len(connected_workers)} workers connected: {list(connected_workers)}")

# 1. PUB (Broker -> UE)
pub = CTX.socket(zmq.PUB)
pub.bind(CFG["endpoint_pubsub"])
print(f"[Manager] PUB socket bound to {CFG['endpoint_pubsub']}")

# 2. ROUTER (UE <-> workers)
router = CTX.socket(zmq.ROUTER)
router.bind(CFG["endpoint_router"])
print(f"[Manager] ROUTER socket bound to {CFG['endpoint_router']}")

# Helper functions for launching workers
def local_launch(cmd, env):
    """Launch worker locally using subprocess"""
    try:
        env_dict = os.environ.copy()
        env_dict.update(env)
        expanded_cmd = os.path.expandvars(cmd)
        
        print(f"[Manager] Launching local command: {expanded_cmd}")
        process = subprocess.Popen(expanded_cmd.split(), env=env_dict)
        return process
    except Exception as e:
        print(f"[Manager] Failed to launch local command: {e}")
        return None

def ssh_launch(rig, cmd, env):
    """Launch worker on remote rig via SSH"""
    if rig == "localhost":
        return local_launch(cmd, env)
    
    try:
        env_exp = " ".join(f"{k}='{v}'" for k, v in env.items())
        worker_id = env.get('WORKER_ID', 'unknown')
        remote_cmd = f"tmux new-session -d -s {worker_id} '{shlex.quote(env_exp + ' ' + cmd)}'"
        
        print(f"[Manager] SSH launching on {rig}: {remote_cmd}")
        result = subprocess.run(["ssh", rig, remote_cmd], 
                              capture_output=True, text=True, timeout=10)
        
        if result.returncode != 0:
            print(f"[Manager] SSH command failed: {result.stderr}")
            return None
        return True
    except Exception as e:
        print(f"[Manager] SSH launch failed: {e}")
        return None

def bind_to_connect_address(bind_addr: str, target_host: str = "localhost") -> str:
    """Convert a bind address (tcp://*:port) to a connect address (tcp://host:port)"""
    if bind_addr.startswith("tcp://*:"):
        port = bind_addr.split(":")[-1]
        return f"tcp://{target_host}:{port}"
    return bind_addr

# Boot all workers
print("[Manager] Launching workers...")
launched_workers = []

for name, worker_config in CFG["workers"].items():
    try:
        env = worker_config.get("env", {})
        
        # Convert bind addresses to connect addresses for workers
        router_endpoint = bind_to_connect_address(CFG["endpoint_router"])
        pub_endpoint = bind_to_connect_address(CFG["endpoint_pubsub"])
        
        env["ROUTER_ENDPOINT"] = router_endpoint
        env["PUB_ENDPOINT"] = pub_endpoint
        
        print(f"[Manager] Worker {name} will connect to:")
        print(f"  ROUTER: {router_endpoint}")
        print(f"  PUB: {pub_endpoint}")
        
        rig = worker_config.get("rig", "localhost")
        cmd = worker_config.get("cmd", "")
        
        if ssh_launch(rig, cmd, env):
            print(f"[Manager] ✓ Launched {name} on {rig}")
            launched_workers.append(name)
        else:
            print(f"[Manager] ✗ Failed to launch {name} on {rig}")
            
    except Exception as e:
        print(f"[Manager] Error launching {name}: {e}")

print(f"[Manager] Successfully launched {len(launched_workers)}/{len(CFG['workers'])} workers")

# FINAL FIX: Smart message routing function with proper status handling
def route_message(sender: bytes, message_data: dict):
    """Route message based on pipeline configuration - FINAL FIXED VERSION"""
    try:
        sender_str = sender.decode()
        pipeline_name = message_data.get("pipeline", "chat_pipeline")
        message_type = message_data.get("cmd", "generate")
        
        print(f"[Router] Received from {sender_str}: {message_type}")
        
        # FIRST: Handle status messages (worker_ready, worker_status, etc.)
        if message_type in ["worker_ready", "worker_status"]:
            status = message_data.get("status", "ready")
            print(f"[Router] Status message from {sender_str}: {status}")
            update_worker_status(sender_str, status)
            return  # Don't route status messages through pipeline
        
        # SECOND: Handle regular pipeline messages
        if router_logic.is_client(sender_str):
            # This is a message FROM a client (UE5, test client)
            # Find the starting worker based on trigger
            next_worker = router_logic.get_trigger_worker(pipeline_name, message_type)
            print(f"[Router] Client {sender_str} -> {next_worker} (trigger: {message_type})")
            
            # Route to starting worker
            if next_worker in connected_workers:
                router.send_multipart([
                    next_worker.encode(),
                    b"",
                    json.dumps(message_data).encode()
                ])
                print(f"[Router] ✓ Routed to worker: {next_worker}")
            else:
                print(f"[Router] ✗ Worker {next_worker} not connected")
                print(f"[Router] Available workers: {list(connected_workers)}")
                
                # Send error to client
                error_data = {
                    "error": f"Worker {next_worker} not available",
                    "available_workers": list(connected_workers),
                    "seq": message_data.get("seq", 0)
                }
                header = {"v": 1, "type": "pipeline.error", "ts": time.time()}
                pub.send_json(header, flags=zmq.SNDMORE)
                pub.send_string(json.dumps(error_data))
        
        elif router_logic.is_worker(sender_str):
            # This is a result FROM a worker
            # Find next worker in pipeline flow
            next_worker = router_logic.get_next_worker(pipeline_name, sender_str)
            
            if next_worker == "ue5":
                # End of pipeline - stream to UE5 via PUB
                header = {
                    "v": 1, 
                    "type": "pipeline.result", 
                    "ts": time.time(),
                    "pipeline": pipeline_name,
                    "final_worker": sender_str
                }
                
                pub.send_json(header, flags=zmq.SNDMORE)
                pub.send_string(json.dumps(message_data))
                print(f"[Router] ✓ Streamed final result to UE5 from {sender_str}")
                
            else:
                # Send to next worker in pipeline
                if next_worker in connected_workers:
                    router.send_multipart([
                        next_worker.encode(),
                        b"",
                        json.dumps(message_data).encode()
                    ])
                    print(f"[Router] ✓ Routed {sender_str} -> {next_worker}")
                else:
                    print(f"[Router] ✗ Next worker {next_worker} not connected")
                    print(f"[Router] Available workers: {list(connected_workers)}")
        
        else:
            print(f"[Router] Unknown sender: {sender_str} (not client or known worker)")
            
    except Exception as e:
        print(f"[Router] Routing error: {e}")
        import traceback
        traceback.print_exc()
        
        # On error, try to send error to UE5
        try:
            header = {"v": 1, "type": "pipeline.error", "ts": time.time()}
            error_data = {"error": str(e), "original_message": message_data}
            pub.send_json(header, flags=zmq.SNDMORE)
            pub.send_string(json.dumps(error_data))
        except:
            print("[Router] Failed to send error message to UE5")

# Main routing loop
def smart_pump():
    """Main message routing loop"""
    poll = zmq.Poller()
    poll.register(router, zmq.POLLIN)
    
    print("[Manager] Smart router started - listening for messages...")
    
    # Status reporting timer
    last_status_time = time.time()
    
    while True:
        try:
            # Poll with timeout to allow for periodic status reports
            socks = dict(poll.poll(5000))  # 5 second timeout
            
            if router in socks:
                # Receive message: [sender_id, empty, message_data]
                frames = router.recv_multipart()
                
                if len(frames) >= 3:
                    sender = frames[0]
                    message_data = json.loads(frames[2])
                    
                    # Route the message
                    route_message(sender, message_data)
                else:
                    print(f"[Router] Invalid message format: {len(frames)} frames")
            
            # Periodic status report
            current_time = time.time()
            if current_time - last_status_time > 10:  # Every 10 seconds
                if connected_workers:
                    print(f"[Manager] Status: {len(connected_workers)} workers connected: {list(connected_workers)}")
                else:
                    print(f"[Manager] Status: No workers connected yet...")
                last_status_time = current_time
                    
        except KeyboardInterrupt:
            print("[Manager] Shutting down...")
            break
        except Exception as e:
            print(f"[Router] Pump error: {e}")
            time.sleep(0.1)  # Brief pause on error

# Start the routing loop in a thread
routing_thread = threading.Thread(target=smart_pump, daemon=True)
routing_thread.start()

print("[Manager] Smart pipeline router running... Press Ctrl-C to stop")
print(f"[Manager] Endpoints: PUB={CFG['endpoint_pubsub']}, ROUTER={CFG['endpoint_router']}")
print(f"[Manager] Workers: {', '.join(launched_workers)}")

# Main loop - keep manager alive
try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    print("\n[Manager] Shutting down gracefully...")
    
    # Clean up
    pub.close()
    router.close()
    CTX.term()
    
    print("[Manager] Shutdown complete")
    sys.exit(0)