# workers/text_postproc.py - Fixed text processing
import sys
import os
import time
import re
from typing import Dict, Any

# Add current directory to path for imports
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from base_worker import BaseWorker

class TextPostProcessor:
    """Fixed text post-processing worker"""
    
    def __init__(self):
        self.worker = BaseWorker("postproc")
        self.processing_count = 0
        
        print("[PostProc] Text post-processor initialized")
    
    def clean_text(self, text: str) -> str:
        """Clean and normalize text"""
        if not text:
            return ""
        
        # Remove extra whitespace
        text = re.sub(r'\s+', ' ', text.strip())
        
        # Fix common punctuation issues
        text = re.sub(r'\s+([,.!?;:])', r'\1', text)
        text = re.sub(r'([.!?])\s*([A-Z])', r'\1 \2', text)
        
        return text
    
    def enhance_text(self, text: str) -> str:
        """Enhance text with better formatting"""
        if not text:
            return ""
        
        # Clean first
        text = self.clean_text(text)
        
        # Add simple enhancement
        if text and not text.endswith('.') and not text.endswith('!') and not text.endswith('?'):
            text += '.'
        
        return text
    
    def process_text(self, text: str, mode: str = "enhance") -> str:
        """Process text according to specified mode"""
        if not text:
            return "[POSTPROC] No input text received"
        
        try:
            if mode == "uppercase":
                return text.upper()
            elif mode == "lowercase":
                return text.lower()
            elif mode == "clean":
                return self.clean_text(text)
            elif mode == "enhance":
                enhanced = self.enhance_text(text)
                return f"[ENHANCED] {enhanced}"
            else:
                # Default: just clean
                return self.enhance_text(text)
                
        except Exception as e:
            print(f"[PostProc] Processing error: {e}")
            return f"[ERROR] Failed to process: {text[:50]}..."
    
    def process_message(self, message: Dict[str, Any]):
        """Process incoming message from pipeline manager"""
        try:
            cmd = message.get("cmd", "")
            
            if cmd == "text":
                # Process text from LLM
                text = message.get("text", "")
                seq = message.get("seq", 0)
                pipeline = message.get("pipeline", "chat_pipeline")
                processing_mode = message.get("mode", "enhance")
                
                self.processing_count += 1
                
                print(f"[PostProc] Processing text (seq={seq})")
                print(f"[PostProc] Input: '{text[:100]}...'")
                
                # Process the text
                processed_text = self.process_text(text, processing_mode)
                
                print(f"[PostProc] Output: '{processed_text[:100]}...'")
                
                # IMPORTANT: Send result back to manager for routing
                result = {
                    "cmd": "processed_text",
                    "text": processed_text,  # Make sure we include the processed text
                    "seq": seq,
                    "pipeline": pipeline,
                    "original_text": text,
                    "processing_mode": processing_mode,
                    "processing_time": time.time(),
                    "processing_count": self.processing_count
                }
                
                success = self.worker.send_result(result)
                if success:
                    print(f"[PostProc] ✓ Sent processed result for seq={seq}")
                else:
                    print(f"[PostProc] ✗ Failed to send result for seq={seq}")
            
            else:
                print(f"[PostProc] Ignoring command: {cmd}")
        
        except Exception as e:
            print(f"[PostProc] Error processing message: {e}")
            print(f"[PostProc] Message was: {message}")
    
    def run(self):
        """Main worker loop"""
        print("[PostProc] Text post-processor ready!")
        
        # Start main processing loop
        self.worker.run_forever(self.process_message)

def main():
    """Main entry point"""
    print("[PostProc] Starting Text Post-Processing Worker")
    
    try:
        processor = TextPostProcessor()
        processor.run()
    except KeyboardInterrupt:
        print("\n[PostProc] Interrupted by user")
    except Exception as e:
        print(f"[PostProc] Fatal error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()