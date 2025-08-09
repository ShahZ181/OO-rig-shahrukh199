# workers/base_worker.py - FIXED: Corrected connection logic
import os
import zmq
import json
import time
import sys
from typing import Optional, Dict, Any

class BaseWorker:
    """
    Robust base class for all pipeline workers.
    Features:
    - Auto-reconnection with exponential backoff
    - Graceful error handling
    - No hardcoded routing (uses manager for routing)
    - Startup order independence
    """
    
    def __init__(self, worker_id: Optional[str] = None):
        # Worker identification
        self.worker_id = worker_id or os.getenv("WORKER_ID", "unknown_worker")
        print(f"[{self.worker_id}] Initializing worker...")
        
        # ZMQ setup
        self.context = zmq.Context.instance()
        self.pub_socket = None
        self.dealer_socket = None
        
        # Connection management
        self.is_connected = False
        self.connection_attempts = 0
        self.max_connection_attempts = 20
        self.retry_delay = 1.0  # Start with 1 second
        self.max_retry_delay = 30.0
        
        # Endpoints from environment
        self.pub_endpoint = os.getenv("PUB_ENDPOINT", "tcp://localhost:4557")
        self.router_endpoint = os.getenv("ROUTER_ENDPOINT", "tcp://localhost:4000")
        
        print(f"[{self.worker_id}] Will connect to:")
        print(f"  PUB: {self.pub_endpoint}")
        print(f"  ROUTER: {self.router_endpoint}")
        
        # Try initial connection
        self.connect()
    
    def connect(self) -> bool:
        """Attempt to connect to manager with robust error handling"""
        try:
            print(f"[{self.worker_id}] Connection attempt {self.connection_attempts + 1}")
            
            # Clean up existing connections
            self._cleanup_sockets()
            
            # Create PUB socket for streaming data directly to UE5
            self.pub_socket = self.context.socket(zmq.PUB)
            self.pub_socket.setsockopt(zmq.LINGER, 1000)  # 1 second linger
            self.pub_socket.connect(self.pub_endpoint)
            
            # Create DEALER socket for commands to/from manager
            self.dealer_socket = self.context.socket(zmq.DEALER)
            self.dealer_socket.setsockopt(zmq.IDENTITY, self.worker_id.encode())
            self.dealer_socket.setsockopt(zmq.LINGER, 1000)
            
            # Set timeouts to prevent blocking
            timeout = 5000  # 5 seconds
            self.dealer_socket.setsockopt(zmq.RCVTIMEO, timeout)
            self.dealer_socket.setsockopt(zmq.SNDTIMEO, timeout)
            
            self.dealer_socket.connect(self.router_endpoint)
            
            # FIXED: Send worker_ready message without checking is_connected first
            test_msg = {
                "cmd": "worker_ready",
                "worker_id": self.worker_id,
                "timestamp": time.time()
            }
            
            # Send the message directly without _safe_send_to_manager
            try:
                message = json.dumps(test_msg).encode()
                self.dealer_socket.send_multipart([b"", message])
                
                # Mark as connected immediately - manager doesn't send ACKs
                self.is_connected = True
                self.connection_attempts = 0
                self.retry_delay = 1.0
                print(f"[{self.worker_id}] ✓ Connected successfully!")
                return True
                
            except Exception as send_error:
                print(f"[{self.worker_id}] Failed to send worker_ready: {send_error}")
                raise send_error
                
        except Exception as e:
            self.is_connected = False
            self.connection_attempts += 1
            
            print(f"[{self.worker_id}] Connection failed: {e}")
            
            if self.connection_attempts >= self.max_connection_attempts:
                print(f"[{self.worker_id}] Max connection attempts reached. Giving up.")
                return False
            
            # Exponential backoff with jitter
            self.retry_delay = min(self.retry_delay * 1.5, self.max_retry_delay)
            jitter = time.time() % 1.0  # Add some randomness
            sleep_time = self.retry_delay + jitter
            
            print(f"[{self.worker_id}] Retrying in {sleep_time:.1f} seconds...")
            time.sleep(sleep_time)
            
            return self.connect()  # Recursive retry
    
    def _cleanup_sockets(self):
        """Safely close existing sockets"""
        for socket in [self.pub_socket, self.dealer_socket]:
            if socket:
                try:
                    socket.close()
                except:
                    pass  # Ignore close errors
        
        self.pub_socket = None
        self.dealer_socket = None
    
    def _safe_send_to_manager(self, data: Dict[str, Any]) -> bool:
        """Safely send message to manager with error handling"""
        if not self.dealer_socket:
            print(f"[{self.worker_id}] No dealer socket available")
            return False
        
        try:
            message = json.dumps(data).encode()
            self.dealer_socket.send_multipart([b"", message], flags=zmq.DONTWAIT)
            return True
        except zmq.Again:
            print(f"[{self.worker_id}] Send timeout to manager")
            return False
        except Exception as e:
            print(f"[{self.worker_id}] Send error to manager: {e}")
            self.is_connected = False
            return False
    
    def stream(self, data_type: str, payload: bytes, meta: Optional[Dict] = None):
        """Stream data directly to UE5 (for high-frequency data like audio/video)"""
        if not self.pub_socket:
            print(f"[{self.worker_id}] Cannot stream - not connected")
            return False
        
        try:
            header = {
                "v": 1,
                "type": data_type,
                "ts": time.time(),
                "worker": self.worker_id,
                "meta": meta or {}
            }
            
            self.pub_socket.send_json(header, flags=zmq.SNDMORE)
            self.pub_socket.send(payload)
            return True
            
        except Exception as e:
            print(f"[{self.worker_id}] Stream error: {e}")
            return False
    
    def send_result(self, result_data: Dict[str, Any]) -> bool:
        """Send result back to manager for pipeline routing"""
        if not self.is_connected:
            print(f"[{self.worker_id}] Cannot send result - not connected to manager")
            if not self.connect():
                return False
        
        # Add worker metadata
        result_data["worker_id"] = self.worker_id
        result_data["timestamp"] = time.time()
        
        success = self._safe_send_to_manager(result_data)
        if not success:
            print(f"[{self.worker_id}] Failed to send result, attempting reconnection...")
            if self.connect():
                success = self._safe_send_to_manager(result_data)
        
        return success
    
    def poll(self, timeout: int = 1000) -> Optional[Dict[str, Any]]:
        """Poll for messages from manager with robust error handling"""
        if not self.dealer_socket or not self.is_connected:
            if not self.connect():
                time.sleep(1)  # Wait before retry
                return None
        
        try:
            # Non-blocking poll
            if self.dealer_socket.poll(timeout):
                frames = self.dealer_socket.recv_multipart(flags=zmq.DONTWAIT)
                if len(frames) >= 2:
                    message_data = json.loads(frames[1])
                    return message_data
            
            return None
            
        except zmq.Again:
            # Timeout - normal case
            return None
        except json.JSONDecodeError as e:
            print(f"[{self.worker_id}] JSON decode error: {e}")
            return None
        except Exception as e:
            print(f"[{self.worker_id}] Poll error: {e}")
            self.is_connected = False
            return None
    
    def run_forever(self, process_message_callback):
        """
        Main worker loop with robust error handling
        
        Args:
            process_message_callback: Function that takes (message_dict) and processes it
        """
        print(f"[{self.worker_id}] Starting optimized main loop...")
        
        consecutive_errors = 0
        max_consecutive_errors = 10
        
        while True:
            try:
                # Poll for messages
                message = self.poll(timeout=1000)
                
                if message:
                    consecutive_errors = 0  # Reset error counter on successful message
                    
                    try:
                        # Call the worker's message processing function
                        process_message_callback(message)
                    except Exception as e:
                        print(f"[{self.worker_id}] Error processing message: {e}")
                        # Continue running even if processing fails
                
                else:
                    # No message received - check if we need to reconnect
                    if not self.is_connected:
                        print(f"[{self.worker_id}] Disconnected, attempting reconnection...")
                        self.connect()
                
            except KeyboardInterrupt:
                print(f"[{self.worker_id}] Shutting down...")
                break
            except Exception as e:
                consecutive_errors += 1
                print(f"[{self.worker_id}] Main loop error {consecutive_errors}: {e}")
                
                if consecutive_errors >= max_consecutive_errors:
                    print(f"[{self.worker_id}] Too many consecutive errors, shutting down")
                    break
                
                time.sleep(1)  # Brief pause on error
        
        # Cleanup
        self._cleanup_sockets()
        print(f"[{self.worker_id}] Worker stopped")
    
    def __del__(self):
        """Cleanup on destruction"""
        self._cleanup_sockets()