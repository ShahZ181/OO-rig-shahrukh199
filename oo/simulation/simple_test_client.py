# simple_test_client.py - Direct ZMQ test to verify manager connectivity
import zmq
import json
import time

def test_manager_connection():
    """Simple test to verify manager is receiving messages"""
    print("[Test] Starting direct ZMQ connection test...")
    
    context = zmq.Context()
    
    # Create DEALER socket like workers do
    socket = context.socket(zmq.DEALER)
    socket.setsockopt(zmq.IDENTITY, b"test_client")
    socket.setsockopt(zmq.RCVTIMEO, 5000)  # 5 second timeout
    socket.setsockopt(zmq.SNDTIMEO, 5000)
    
    try:
        print("[Test] Connecting to tcp://localhost:4000...")
        socket.connect("tcp://localhost:4000")
        
        # Give it a moment to connect
        time.sleep(0.5)
        
        # Send test message
        test_msg = {
            "cmd": "worker_ready",
            "worker_id": "test_client",
            "timestamp": time.time()
        }
        
        print(f"[Test] Sending: {test_msg}")
        socket.send_multipart([b"", json.dumps(test_msg).encode()])
        print("[Test] Message sent successfully!")
        
        # Wait for response
        print("[Test] Waiting for response...")
        if socket.poll(3000):  # 3 second wait
            frames = socket.recv_multipart()
            print(f"[Test] Received {len(frames)} frames")
            if len(frames) >= 2:
                try:
                    response = json.loads(frames[1])
                    print(f"[Test] Response: {response}")
                except Exception as e:
                    print(f"[Test] Response parse error: {e}")
                    print(f"[Test] Raw response: {frames}")
        else:
            print("[Test] No response received")
        
        print("[Test] ✓ Connection test completed")
        
    except Exception as e:
        print(f"[Test] Connection failed: {e}")
        print(f"[Test] Error type: {type(e)}")
    finally:
        socket.close()
        context.term()

if __name__ == "__main__":
    test_manager_connection()