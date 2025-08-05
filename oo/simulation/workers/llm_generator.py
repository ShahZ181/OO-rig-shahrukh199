# workers/llm_generator.py - Robust LLM worker with auto-routing
import argparse
import time
import sys
import os
from pathlib import Path

# Add current directory to path for imports
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from base_worker import BaseWorker

class LLMGenerator:
    """Robust LLM generator worker with automatic model loading and error handling"""
    
    def __init__(self, model_path: str):
        self.model_path = Path(model_path)
        self.worker = BaseWorker("llm_generator")
        self.model = None
        self.tokenizer = None
        self.generator = None
        self.cache = None
        self.sampler = None
        
        # Model loading state
        self.model_loaded = False
        self.loading_model = False
        
        print(f"[LLM] Initialized with model path: {self.model_path}")
        
        # Try to load model immediately
        self.load_model()
    
    def load_model(self) -> bool:
        """Load the LLM model with robust error handling"""
        if self.model_loaded or self.loading_model:
            return self.model_loaded
        
        self.loading_model = True
        print(f"[LLM] Loading model from: {self.model_path}")
        
        try:
            # Check if model path exists
            if not self.model_path.exists():
                print(f"[LLM] WARNING: Model path does not exist: {self.model_path}")
                print(f"[LLM] Falling back to dummy mode")
                self.model_loaded = False
                self.loading_model = False
                return False
            
            # Try to import ExLlama V2
            try:
                from exllamav2 import ExLlamaV2, ExLlamaV2Config, ExLlamaV2Cache, ExLlamaV2Tokenizer
                from exllamav2.generator import ExLlamaV2BaseGenerator, ExLlamaV2Sampler
                
                print("[LLM] ExLlama V2 modules imported successfully")
                
                # Load model configuration
                config = ExLlamaV2Config()
                config.model_dir = str(self.model_path)
                config.prepare()
                
                # Load model components
                print("[LLM] Loading model...")
                self.model = ExLlamaV2(config)
                
                print("[LLM] Loading tokenizer...")
                self.tokenizer = ExLlamaV2Tokenizer(config)
                
                print("[LLM] Creating cache...")
                self.cache = ExLlamaV2Cache(self.model)
                
                print("[LLM] Setting up generator...")
                self.generator = ExLlamaV2BaseGenerator(self.model, self.cache, self.tokenizer)
                
                print("[LLM] Warming up generator...")
                self.generator.warmup()
                
                # Configure sampler
                self.sampler = ExLlamaV2Sampler.Settings()
                self.sampler.top_p = 0.8
                self.sampler.top_k = 50
                self.sampler.temperature = 0.7
                self.sampler.token_repetition_penalty = 1.1
                
                self.model_loaded = True
                print("[LLM] ✓ Model loaded successfully!")
                
            except ImportError as e:
                print(f"[LLM] ExLlama V2 not available: {e}")
                print("[LLM] Falling back to dummy mode")
                self.model_loaded = False
                
        except Exception as e:
            print(f"[LLM] Model loading failed: {e}")
            print("[LLM] Falling back to dummy mode")
            self.model_loaded = False
        
        finally:
            self.loading_model = False
        
        return self.model_loaded
    
    def generate_text(self, prompt: str, max_tokens: int = 256) -> str:
        """Generate text with the loaded model or fallback to dummy response"""
        
        if not self.model_loaded:
            # Dummy response for testing/fallback
            response = f"[DUMMY LLM] Response to: '{prompt[:50]}...' (Model not loaded - using dummy mode)"
            print(f"[LLM] Generated dummy response: {response[:100]}...")
            return response
        
        try:
            print(f"[LLM] Generating response to: {prompt[:50]}...")
            
            # Generate with actual model
            response = self.generator.generate_simple(
                prompt, 
                self.sampler, 
                max_tokens,
                seed=int(time.time()) % 1000000  # Random seed based on time
            )
            
            print(f"[LLM] ✓ Generated {len(response)} characters")
            return response.strip()
            
        except Exception as e:
            print(f"[LLM] Generation error: {e}")
            # Fallback to dummy on error
            fallback = f"[ERROR] Failed to generate response: {str(e)[:100]}"
            return fallback
    
    def process_message(self, message: dict):
        """Process incoming message from pipeline manager"""
        try:
            cmd = message.get("cmd", "")
            
            if cmd == "generate":
                # Extract generation parameters
                prompt = message.get("prompt", "Hello!")
                seq = message.get("seq", 0)
                max_tokens = message.get("max_tokens", 256)
                pipeline = message.get("pipeline", "chat_pipeline")
                
                print(f"[LLM] Processing generation request (seq={seq})")
                
                # Generate response
                generated_text = self.generate_text(prompt, max_tokens)
                
                # Send result back to manager for auto-routing (NO HARDCODED DESTINATION!)
                result = {
                    "cmd": "text",  # Output type for next worker
                    "text": generated_text,
                    "seq": seq,
                    "pipeline": pipeline,
                    "original_prompt": prompt,
                    "generation_time": time.time()
                }
                
                success = self.worker.send_result(result)
                if success:
                    print(f"[LLM] ✓ Sent result for seq={seq}")
                else:
                    print(f"[LLM] ✗ Failed to send result for seq={seq}")
            
            elif cmd == "worker_ready":
                # Ignore heartbeat messages
                pass
            
            elif cmd == "reload_model":
                # Hot reload model
                print("[LLM] Reloading model...")
                self.model_loaded = False
                self.load_model()
                
                # Send status back
                status = {
                    "cmd": "model_status",
                    "loaded": self.model_loaded,
                    "model_path": str(self.model_path)
                }
                self.worker.send_result(status)
            
            else:
                print(f"[LLM] Unknown command: {cmd}")
                
        except Exception as e:
            print(f"[LLM] Error processing message: {e}")
    
    def run(self):
        """Main worker loop"""
        print(f"[LLM] Worker ready! Model loaded: {self.model_loaded}")
        
        # Send ready status
        ready_msg = {
            "cmd": "worker_status",
            "status": "ready",
            "model_loaded": self.model_loaded,
            "model_path": str(self.model_path)
        }
        self.worker.send_result(ready_msg)
        
        # Start main processing loop
        self.worker.run_forever(self.process_message)

def main():
    """Main entry point with command line argument parsing"""
    parser = argparse.ArgumentParser(description="LLM Generator Worker")
    parser.add_argument("--model", required=True, help="Path to the model directory")
    parser.add_argument("--max-tokens", type=int, default=256, help="Maximum tokens to generate")
    
    args = parser.parse_args()
    
    print(f"[LLM] Starting LLM Generator Worker")
    print(f"[LLM] Model path: {args.model}")
    print(f"[LLM] Max tokens: {args.max_tokens}")
    
    # Create and run worker
    try:
        generator = LLMGenerator(args.model)
        generator.run()
    except KeyboardInterrupt:
        print("\n[LLM] Interrupted by user")
    except Exception as e:
        print(f"[LLM] Fatal error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()