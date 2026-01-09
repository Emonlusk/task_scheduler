#!/usr/bin/env python
"""
Quick Start Script - Launch Task Scheduler Locally.

This script helps you quickly start the task scheduler for development/testing.
"""

import os
import sys
import subprocess
import time

def check_redis():
    """Check if Redis is running."""
    try:
        import redis
        client = redis.Redis(host='localhost', port=6379, decode_responses=True)
        client.ping()
        print("✓ Redis is running")
        return True
    except:
        print("✗ Redis is not running")
        return False

def start_redis_docker():
    """Start Redis using Docker."""
    print("\nStarting Redis with Docker...")
    try:
        subprocess.run([
            "docker", "run", "-d",
            "--name", "task-scheduler-redis",
            "-p", "6379:6379",
            "redis:7-alpine"
        ], check=True)
        print("✓ Redis started in Docker")
        time.sleep(2)
        return True
    except subprocess.CalledProcessError:
        print("✗ Failed to start Redis in Docker")
        return False

def install_dependencies():
    """Install Python dependencies."""
    print("\nInstalling dependencies...")
    try:
        subprocess.run([
            sys.executable, "-m", "pip", "install", "-r", "requirements.txt"
        ], check=True)
        print("✓ Dependencies installed")
        return True
    except subprocess.CalledProcessError:
        print("✗ Failed to install dependencies")
        return False

def create_env_file():
    """Create .env file from .env.example if not exists."""
    if not os.path.exists(".env"):
        if os.path.exists(".env.example"):
            print("\nCreating .env file...")
            with open(".env.example", "r") as src:
                with open(".env", "w") as dst:
                    dst.write(src.read())
            print("✓ .env file created")
        else:
            print("✗ .env.example not found")
            return False
    else:
        print("✓ .env file already exists")
    return True

def run_tests():
    """Run unit tests."""
    print("\nRunning unit tests...")
    try:
        result = subprocess.run([
            sys.executable, "-m", "pytest",
            "tests/unit/",
            "-v",
            "--tb=short"
        ])
        if result.returncode == 0:
            print("✓ All tests passed")
            return True
        else:
            print("⚠ Some tests failed")
            return False
    except subprocess.CalledProcessError:
        print("✗ Failed to run tests")
        return False

def start_server():
    """Start the FastAPI server."""
    print("\n" + "="*50)
    print("Starting Task Scheduler API Server...")
    print("="*50)
    print("\nAPI Documentation: http://localhost:8000/docs")
    print("Health Check: http://localhost:8000/api/v1/health")
    print("Metrics: http://localhost:8000/api/v1/metrics")
    print("\nPress Ctrl+C to stop\n")
    
    try:
        subprocess.run([
            sys.executable, "-m", "uvicorn",
            "src.api.app:app",
            "--host", "0.0.0.0",
            "--port", "8000",
            "--reload"
        ])
    except KeyboardInterrupt:
        print("\n\nShutting down...")

def main():
    """Main function."""
    print("="*50)
    print("Task Scheduler Quick Start")
    print("="*50)
    
    # Check Python version
    if sys.version_info < (3, 9):
        print("✗ Python 3.9 or higher is required")
        sys.exit(1)
    print(f"✓ Python {sys.version_info.major}.{sys.version_info.minor}")
    
    # Check if Redis is running
    if not check_redis():
        response = input("\nRedis is not running. Start with Docker? (y/n): ")
        if response.lower() == 'y':
            if not start_redis_docker():
                print("\nPlease start Redis manually and try again.")
                sys.exit(1)
            if not check_redis():
                print("\nRedis started but not responding. Waiting...")
                time.sleep(3)
                if not check_redis():
                    sys.exit(1)
        else:
            print("\nPlease start Redis manually and try again.")
            print("Docker: docker run -d -p 6379:6379 redis:7-alpine")
            print("Or: redis-server")
            sys.exit(1)
    
    # Install dependencies
    if not install_dependencies():
        sys.exit(1)
    
    # Create .env file
    if not create_env_file():
        sys.exit(1)
    
    # Ask if user wants to run tests
    response = input("\nRun unit tests? (y/n): ")
    if response.lower() == 'y':
        run_tests()
    
    # Start server
    start_server()

if __name__ == "__main__":
    main()
