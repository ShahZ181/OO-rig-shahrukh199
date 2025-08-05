# setup.py - Easy setup script for the pipeline system
import os
import sys
import subprocess
from pathlib import Path

def print_header(title):
    """Print a formatted header"""
    print(f"\n{'='*60}")
    print(f"{title:^60}")
    print(f"{'='*60}")

def check_conda_env():
    """Check if we're in the right conda environment"""
    current_env = os.environ.get('CONDA_DEFAULT_ENV', 'base')
    print(f"Current conda environment: {current_env}")
    
    if current_env != 'OO':
        print("❌ You're not in the 'OO' conda environment!")
        print("Please run: conda activate OO")
        return False
    
    print("✅ Conda environment OK")
    return True

def check_python_packages():
    """Check if required Python packages are installed"""
    required_packages = [
        'zmq',
        'yaml', 
        'json',
        'threading'
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            if package == 'zmq':
                import zmq
            elif package == 'yaml':
                import yaml
            elif package == 'json':
                import json
            elif package == 'threading':
                import threading
            print(f"✅ {package}")
        except ImportError:
            print(f"❌ {package}")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\nMissing packages: {missing_packages}")
        print("Install with: pip install " + " ".join(missing_packages))
        return False
    
    return True

def check_file_structure():
    """Check if all required files are present"""
    required_files = [
        'manager.py',
        'manager.yaml',
        'pipeline.yaml',
        'workers/base_worker.py',
        'workers/llm_generator.py',
        'workers/text_postproc.py'
    ]
    
    missing_files = []
    
    for file_path in required_files:
        if os.path.exists(file_path):
            print(f"✅ {file_path}")
        else:
            print(f"❌ {file_path}")
            missing_files.append(file_path)
    
    if missing_files:
        print(f"\nMissing files: {missing_files}")
        print("Make sure you've created all the Python scripts!")
        return False
    
    return True

def check_models_directory():
    """Check models directory setup"""
    models_root = os.environ.get('MODELS_ROOT')
    
    if not models_root:
        print("❌ MODELS_ROOT environment variable not set")
        print("Run: export MODELS_ROOT=~/Documents/models")
        return False
    
    models_path = Path(models_root).expanduser()
    
    if not models_path.exists():
        print(f"❌ Models directory doesn't exist: {models_path}")
        print(f"Create it with: mkdir -p {models_path}")
        return False
    
    print(f"✅ Models directory: {models_path}")
    
    # List available models
    model_dirs = [d for d in models_path.iterdir() if d.is_dir()]
    if model_dirs:
        print(f"Available models:")
        for model_dir in model_dirs[:5]:  # Show first 5
            print(f"  - {model_dir.name}")
    else:
        print("⚠️  No models found in directory")
        print("You may need to download a model for LLM generation")
    
    return True

def test_zmq_ports():
    """Test if ZMQ ports are available"""
    import zmq
    
    context = zmq.Context()
    ports_to_test = [4000, 4557]
    
    for port in ports_to_test:
        try:
            # Try to bind to the port
            socket = context.socket(zmq.REP)
            socket.bind(f"tcp://*:{port}")
            socket.close()
            print(f"✅ Port {port} available")
        except zmq.ZMQError as e:
            print(f"❌ Port {port} in use or unavailable: {e}")
            context.term()
            return False
    
    context.term()
    return True

def run_quick_test():
    """Run a quick test of the system"""
    print("Running quick pipeline test...")
    
    try:
        # Start manager in background
        print("Starting manager...")
        manager_process = subprocess.Popen(
            [sys.executable, 'manager.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        
        # Wait a moment for startup
        import time
        time.sleep(3)
        
        # Check if manager is still running
        if manager_process.poll() is None:
            print("✅ Manager started successfully")
            
            # Stop manager
            manager_process.terminate()
            manager_process.wait(timeout=5)
            print("✅ Manager stopped cleanly")
            return True
        else:
            stdout, stderr = manager_process.communicate()
            print(f"❌ Manager failed to start")
            print(f"Error: {stderr.decode()}")
            return False
            
    except Exception as e:
        print(f"❌ Test failed: {e}")
        return False

def print_next_steps():
    """Print instructions for next steps"""
    print_header("NEXT STEPS")
    
    print("1. START THE PIPELINE:")
    print("   cd ~/Documents/oo/simulation")
    print("   conda activate OO")
    print("   export MODELS_ROOT=~/Documents/models")
    print("   python manager.py")
    print()
    
    print("2. TEST THE PIPELINE:")
    print("   # In another terminal:")
    print("   cd ~/Documents/oo/simulation") 
    print("   conda activate OO")
    print("   python test_pipeline.py")
    print()
    
    print("3. LAUNCH UE5:")
    print("   - Open your UE5 project")
    print("   - Make sure ZMQBridge actor is in the level")
    print("   - Press Play")
    print("   - Should see 'Connected to pipeline' message")
    print()
    
    print("4. VERIFY FULL FLOW:")
    print("   UE5 -> Manager -> LLM -> PostProc -> UE5")
    print("   You should see AI responses in UE5!")

def main():
    """Main setup function"""
    print_header("PIPELINE SETUP CHECKER")
    
    print("This script verifies your pipeline setup is ready to run.")
    print("It checks conda environment, packages, files, and configuration.")
    
    all_checks_passed = True
    
    # Run all checks
    print_header("CHECKING CONDA ENVIRONMENT")
    if not check_conda_env():
        all_checks_passed = False
    
    print_header("CHECKING PYTHON PACKAGES")
    if not check_python_packages():
        all_checks_passed = False
    
    print_header("CHECKING FILE STRUCTURE")
    if not check_file_structure():
        all_checks_passed = False
    
    print_header("CHECKING MODELS DIRECTORY")
    if not check_models_directory():
        all_checks_passed = False
    
    print_header("CHECKING ZMQ PORTS")
    if not test_zmq_ports():
        all_checks_passed = False
    
    # Summary
    print_header("SETUP STATUS")
    if all_checks_passed:
        print("🎉 ALL CHECKS PASSED!")
        print("Your pipeline setup is ready to run!")
        
        # Offer to run quick test
        response = input("\nRun quick test? (y/n): ").lower()
        if response == 'y':
            print_header("RUNNING QUICK TEST")
            if run_quick_test():
                print("🎉 Quick test passed!")
            else:
                print("❌ Quick test failed - check the errors above")
        
        print_next_steps()
        
    else:
        print("❌ Some checks failed!")
        print("Please fix the issues above before running the pipeline.")
        print("\nCommon fixes:")
        print("- conda activate OO")
        print("- pip install pyzmq pyyaml")
        print("- export MODELS_ROOT=~/Documents/models")
        print("- Create missing Python files from the artifacts")

if __name__ == "__main__":
    main()