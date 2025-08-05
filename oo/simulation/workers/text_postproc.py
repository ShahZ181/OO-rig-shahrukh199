# workers/text_postproc.py - Robust text post-processing worker
import sys
import os
import time
import re
from typing import Dict, Any

# Add current directory to path for imports
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from base_worker import BaseWorker

class TextPostProcessor:
    """Robust text post-processing worker with various text enhancement features"""
    
    def __init__(self):
        self.worker = BaseWorker("postproc")
        self.processing_count = 0
        
        print("[PostProc] Text post-processor initialized")
        print("[PostProc] Available processing modes:")
        print("  - uppercase: Convert to uppercase")
        print("  - lowercase: Convert to lowercase") 
        print("  - clean: Remove extra whitespace and clean formatting")
        print("  - enhance: Add emphasis and improve readability")
        print("  - sentiment: Add sentiment indicators")
    
    def clean_text(self, text: str) -> str:
        """Clean and normalize text"""
        if not text:
            return ""
        
        # Remove extra whitespace
        text = re.sub(r'\s+', ' ', text.strip())
        
        # Fix common punctuation issues
        text = re.sub(r'\s+([,.!?;:])', r'\1', text)  # Remove space before punctuation
        text = re.sub(r'([.!?])\s*([A-Z])', r'\1 \2', text)  # Ensure space after sentence endings
        
        # Fix quotes
        text = re.sub(r'\s*"\s*', '"', text)
        
        return text
    
    def enhance_text(self, text: str) -> str:
        """Enhance text with better formatting and emphasis"""
        if not text:
            return ""
        
        # Clean first
        text = self.clean_text(text)
        
        # Add emphasis to important words (simple heuristic)
        emphasis_words = ['important', 'critical', 'urgent', 'warning', 'error', 'success']
        for word in emphasis_words:
            pattern = r'\b' + re.escape(word) + r'\b'
            text = re.sub(pattern, f'**{word.upper()}**', text, flags=re.IGNORECASE)
        
        # Improve sentence structure
        sentences = text.split('. ')
        enhanced_sentences = []
        
        for sentence in sentences:
            sentence = sentence.strip()
            if sentence and not sentence.endswith('.'):
                sentence += '.'
            if sentence:
                enhanced_sentences.append(sentence)
        
        return ' '.join(enhanced_sentences)
    
    def add_sentiment_indicators(self, text: str) -> str:
        """Add simple sentiment indicators to text"""
        if not text:
            return ""
        
        text = text.lower()
        
        # Simple sentiment detection
        positive_words = ['good', 'great', 'excellent', 'amazing', 'wonderful', 'fantastic', 'love', 'like', 'happy', 'joy']
        negative_words = ['bad', 'terrible', 'awful', 'horrible', 'hate', 'dislike', 'sad', 'angry', 'disappointed']
        
        positive_count = sum(1 for word in positive_words if word in text)
        negative_count = sum(1 for word in negative_words if word in text)
        
        # Add sentiment prefix
        if positive_count > negative_count:
            return f"[POSITIVE] {text}"
        elif negative_count > positive_count:
            return f"[NEGATIVE] {text}"
        else:
            return f"[NEUTRAL] {text}"
    
    def process_text(self, text: str, mode: str = "enhance") -> str:
        """Process text according to specified mode"""
        if not text:
            return ""
        
        try:
            if mode == "uppercase":
                return text.upper()
            elif mode == "lowercase":
                return text.lower()
            elif mode == "clean":
                return self.clean_text(text)
            elif mode == "enhance":
                return self.enhance_text(text)
            elif mode == "sentiment":
                return self.add_sentiment_indicators(text)
            else:
                # Default: clean and enhance
                enhanced = self.enhance_text(text)
                return f"[PROCESSED] {enhanced}"
                
        except Exception as e:
            print(f"[PostProc] Processing error: {e}")
            return f"[ERROR] Failed to process text: {text[:100]}..."
    
    def process_message(self, message: Dict[str, Any]):
        """Process incoming message from pipeline manager"""
        try:
            cmd = message.get("cmd", "")
            
            if cmd == "text":
                # Process text from LLM or other sources
                text = message.get("text", "")
                seq = message.get("seq", 0)
                pipeline = message.get("pipeline", "chat_pipeline")
                processing_mode = message.get("mode", "enhance")
                
                self.processing_count += 1
                
                print(f"[PostProc] Processing text (seq={seq}, count={self.processing_count})")
                print(f"[PostProc] Input: {text[:100]}...")
                
                # Process the text
                processed_text = self.process_text(text, processing_mode)
                
                print(f"[PostProc] Output: {processed_text[:100]}...")
                
                # Send result back to manager for auto-routing (NO HARDCODED DESTINATION!)
                result = {
                    "cmd": "processed_text",  # Output type for next worker
                    "text": processed_text,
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
            
            elif cmd == "worker_ready":
                # Ignore heartbeat messages
                pass
            
            elif cmd == "set_mode":
                # Change processing mode
                new_mode = message.get("mode", "enhance")
                print(f"[PostProc] Processing mode changed to: {new_mode}")
                
                # Send acknowledgment
                ack = {
                    "cmd": "mode_changed",
                    "mode": new_mode,
                    "timestamp": time.time()
                }
                self.worker.send_result(ack)
            
            elif cmd == "get_stats":
                # Return processing statistics
                stats = {
                    "cmd": "stats",
                    "processing_count": self.processing_count,
                    "uptime": time.time(),
                    "worker_id": "postproc"
                }
                self.worker.send_result(stats)
            
            else:
                print(f"[PostProc] Unknown command: {cmd}")
        
        except Exception as e:
            print(f"[PostProc] Error processing message: {e}")
            
            # Send error response
            error_response = {
                "cmd": "processing_error",
                "error": str(e),
                "original_message": message,
                "timestamp": time.time()
            }
            self.worker.send_result(error_response)
    
    def run(self):
        """Main worker loop"""
        print("[PostProc] Text post-processor ready!")
        
        # Send ready status
        ready_msg = {
            "cmd": "worker_status",
            "status": "ready",
            "capabilities": ["uppercase", "lowercase", "clean", "enhance", "sentiment"],
            "processing_count": self.processing_count
        }
        self.worker.send_result(ready_msg)
        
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