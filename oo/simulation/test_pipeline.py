# test_pipeline.py - Complete pipeline test script
import zmq
import json
import time
import threading
import sys
from typing import List, Dict

class PipelineTester:
    """Complete pipeline tester that simulates UE5 client"""
    
    def __init__(self):
        self.context = zmq.Context()
        self.dealer = None
        self.subscriber = None
        self.running = True
        self.results = []
        
        print("[Tester] Pipeline tester initialized")
    
    def connect(self):
        """Connect to pipeline manager"""
        try:
            # DEALER socket for sending commands
            self.dealer = self.context.socket(zmq.DEALER)
            self.dealer.setsockopt(zmq.IDENTITY, b'test_client')
            self.dealer.setsockopt(zmq.RCVTIMEO, 5000)  # 5 second timeout
            self.dealer.setsockopt(zmq.SNDTIMEO, 5000)
            self.dealer.connect('tcp://localhost:4000')
            
            # SUB socket for receiving results
            self.subscriber = self.context.socket(zmq.SUB)
            self.subscriber.connect('tcp://localhost:4557')
            self.subscriber.setsockopt(zmq.SUBSCRIBE, b'')  # Subscribe to all
            self.subscriber.setsockopt(zmq.RCVTIMEO, 1000)  # 1 second timeout
            
            print("[Tester] ✓ Connected to pipeline manager")
            return True
            
        except Exception as e:
            print(f"[Tester] Connection failed: {e}")
            return False
    
    def listen_for_results(self):
        """Listen for pipeline results in background thread"""
        print("[Tester] Starting result listener...")
        
        while self.running:
            try:
                if self.subscriber:
                    # Receive header and payload
                    header = self.subscriber.recv_json(zmq.DONTWAIT)
                    payload = self.subscriber.recv_string(zmq.DONTWAIT)
                    
                    result = {
                        'header': header,
                        'payload': json.loads(payload),
                        'timestamp': time.time()
                    }
                    
                    self.results.append(result)
                    
                    print(f"[Tester] 🎉 RESULT RECEIVED!")
                    print(f"  Type: {header.get('type', 'unknown')}")
                    print(f"  Data: {payload[:100]}...")
                    
            except zmq.Again:
                # Timeout - normal
                time.sleep(0.1)
            except Exception as e:
                if self.running:  # Only log if we're supposed to be running
                    print(f"[Tester] Listen error: {e}")
                time.sleep(0.1)
    
    def send_prompt(self, prompt: str, seq: int = None) -> bool:
        """Send a prompt to the pipeline"""
        if not self.dealer:
            print("[Tester] Not connected!")
            return False
        
        if seq is None:
            seq = int(time.time()) % 10000
        
        message = {
            'cmd': 'generate',
            'prompt': prompt,
            'seq': seq,
            'pipeline': 'chat_pipeline',
            'test': True
        }
        
        try:
            self.dealer.send_multipart([
                b'',  # Empty delimiter
                json.dumps(message).encode()
            ])
            
            print(f"[Tester] 📤 SENT: {prompt}")
            return True
            
        except Exception as e:
            print(f"[Tester] Send error: {e}")
            return False
    
    def run_test_sequence(self):
        """Run a sequence of test prompts"""
        test_prompts = [
            "Hello, how are you?",
            "Tell me a joke",
            "Explain quantum computing",
            "What's the meaning of life?",
            "Write a short poem about AI"
        ]
        
        print(f"[Tester] Running test sequence with {len(test_prompts)} prompts...")
        
        # Start result listener
        listener_thread = threading.Thread(target=self.listen_for_results, daemon=True)
        listener_thread.start()
        
        # Send test prompts
        for i, prompt in enumerate(test_prompts, 1):
            print(f"\n[Tester] Test {i}/{len(test_prompts)}")
            
            if self.send_prompt(prompt, seq=i):
                time.sleep(2)  # Wait between prompts
            else:
                print(f"[Tester] Failed to send prompt {i}")
        
        # Wait for all results
        print(f"\n[Tester] Waiting for results...")
        wait_time = 30  # 30 seconds max wait
        start_time = time.time()
        
        while len(self.results) < len(test_prompts) and (time.time() - start_time) < wait_time:
            time.sleep(0.5)
            remaining = wait_time - (time.time() - start_time)
            print(f"[Tester] Results: {len(self.results)}/{len(test_prompts)}, timeout in {remaining:.1f}s", end='\r')
        
        print(f"\n[Tester] Test completed!")
        return self.results
    
    def print_results_summary(self):
        """Print a summary of all results"""
        print(f"\n{'='*60}")
        print(f"PIPELINE TEST RESULTS SUMMARY")
        print(f"{'='*60}")
        print(f"Total results received: {len(self.results)}")
        
        for i, result in enumerate(self.results, 1):
            header = result['header']
            payload = result['payload']
            
            print(f"\nResult {i}:")
            print(f"  Type: {header.get('type', 'unknown')}")
            print(f"  Sequence: {payload.get('seq', 'unknown')}")  
            print(f"  Text: {payload.get('text', 'No text')[:100]}...")
            print(f"  Pipeline: {payload.get('pipeline', 'unknown')}")
            print(f"  Processing time: {header.get('ts', 0):.3f}")
        
        # Success rate
        expected_results = 5  # Number of test prompts
        success_rate = (len(self.results) / expected_results) * 100
        
        print(f"\n{'='*60}")
        print(f"SUCCESS RATE: {success_rate:.1f}% ({len(self.results)}/{expected_results})")
        
        if success_rate >= 100:
            print("🎉 ALL TESTS PASSED! Pipeline is working perfectly!")
        elif success_rate >= 80:
            print("✅ Most tests passed. Pipeline is mostly working.")
        elif success_rate >= 50:
            print("⚠️  Some tests passed. Check for issues.")
        else:
            print("❌ Most tests failed. Check pipeline setup.")
        
        print(f"{'='*60}\n")
    
    def cleanup(self):
        """Clean up connections"""
        self.running = False
        
        if self.dealer:
            self.dealer.close()
        if self.subscriber:
            self.subscriber.close()
        if self.context:
            self.context.term()

def main():
    """Main test function"""
    print("="*60)
    print("PIPELINE INTEGRATION TEST")
    print("="*60)
    print("This script tests the complete UE5 <-> Pipeline flow:")
    print("1. Connects to pipeline manager")
    print("2. Sends test prompts")
    print("3. Receives and validates results")
    print("4. Reports success/failure")
    print("="*60)
    
    # Check if manager is likely running
    print("\nMake sure the pipeline manager is running:")
    print("  cd ~/Documents/oo/simulation")
    print("  conda activate OO")
    print("  python manager.py")
    print("\nStarting test in 3 seconds...")
    time.sleep(3)
    
    tester = PipelineTester()
    
    try:
        # Connect to pipeline
        if not tester.connect():
            print("❌ Failed to connect to pipeline manager")
            print("Make sure 'python manager.py' is running!")
            return
        
        # Run tests
        results = tester.run_test_sequence()
        
        # Print summary
        tester.print_results_summary()
        
    except KeyboardInterrupt:
        print("\n[Tester] Test interrupted by user")
    except Exception as e:
        print(f"[Tester] Test error: {e}")
    finally:
        tester.cleanup()

if __name__ == "__main__":
    main()