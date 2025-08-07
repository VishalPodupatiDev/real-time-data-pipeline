#!/usr/bin/env python3
"""
Quick Start Script for Real-time Data Pipeline
Simple script to get the pipeline running quickly
"""

import os
import sys
import subprocess
import time

def print_banner():
    """Print startup banner"""
    print("=" * 60)
    print("🚀 Real-time Data Pipeline Demo")
    print("=" * 60)
    print("Technologies: Kafka + Spark Streaming + Redis + PostgreSQL")
    print("Features: Real-time processing, Data enrichment, Anomaly detection")
    print("=" * 60)

def check_prerequisites():
    """Check if required tools are installed"""
    print("🔍 Checking prerequisites...")
    
    # Check Docker
    try:
        subprocess.run(['docker', '--version'], check=True, capture_output=True)
        print("✅ Docker is installed")
    except (subprocess.CalledProcessError, FileNotFoundError):
        print("❌ Docker is not installed. Please install Docker first.")
        return False
    
    # Check Docker Compose
    try:
        subprocess.run(['docker-compose', '--version'], check=True, capture_output=True)
        print("✅ Docker Compose is installed")
    except (subprocess.CalledProcessError, FileNotFoundError):
        print("❌ Docker Compose is not installed. Please install Docker Compose first.")
        return False
    
    # Check Python
    if sys.version_info >= (3, 8):
        print("✅ Python 3.8+ is available")
    else:
        print("❌ Python 3.8+ is required")
        return False
    
    return True

def install_dependencies():
    """Install Python dependencies"""
    print("📦 Installing Python dependencies...")
    try:
        subprocess.run([sys.executable, '-m', 'pip', 'install', '-r', 'requirements.txt'], check=True)
        print("✅ Dependencies installed successfully")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed to install dependencies: {e}")
        return False

def start_services():
    """Start Docker services"""
    print("🐳 Starting Docker services...")
    try:
        subprocess.run(['docker-compose', 'up', '-d'], check=True)
        print("✅ Docker services started")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed to start Docker services: {e}")
        return False

def wait_for_services():
    """Wait for services to be ready"""
    print("⏳ Waiting for services to be ready...")
    services = ['kafka', 'redis', 'postgres', 'spark-master']
    
    for i in range(12):  # Wait up to 2 minutes
        ready = True
        for service in services:
            try:
                result = subprocess.run(
                    ['docker', 'exec', service, 'echo', 'ready'],
                    capture_output=True,
                    timeout=5
                )
                if result.returncode != 0:
                    ready = False
                    break
            except (subprocess.TimeoutExpired, subprocess.CalledProcessError):
                ready = False
                break
        
        if ready:
            print("✅ All services are ready!")
            return True
        
        print(f"⏳ Still waiting... ({i+1}/12)")
        time.sleep(10)
    
    print("❌ Timeout waiting for services")
    return False

def initialize_data():
    """Initialize Redis with sample data"""
    print("📊 Initializing Redis with sample data...")
    try:
        subprocess.run([sys.executable, 'src/init_redis.py'], check=True)
        print("✅ Redis initialized successfully")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed to initialize Redis: {e}")
        return False

def show_next_steps():
    """Show next steps to the user"""
    print("\n" + "=" * 60)
    print("🎉 Pipeline is ready!")
    print("=" * 60)
    print("\n📋 Next steps:")
    print("1. Start the Spark streaming job:")
    print("   docker exec -it spark-master spark-submit \\")
    print("     --master spark://spark-master:7077 \\")
    print("     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 \\")
    print("     --conf 'spark.sql.streaming.checkpointLocation=/tmp/checkpoint' \\")
    print("     /opt/bitnami/spark/src/spark_job.py")
    print("\n2. Run the data producer:")
    print("   python src/producer.py")
    print("\n3. Start the dashboard (optional):")
    print("   streamlit run src/dashboard.py")
    print("\n4. Monitor the pipeline:")
    print("   - Spark UI: http://localhost:8080")
    print("   - Dashboard: http://localhost:8501")
    print("   - PostgreSQL: docker exec -it postgres psql -U pipeline_user -d pipeline_db")
    print("\n5. Or use the convenience script:")
    print("   python src/run_pipeline.py")
    print("\n" + "=" * 60)

def main():
    """Main function"""
    print_banner()
    
    # Check prerequisites
    if not check_prerequisites():
        print("\n❌ Prerequisites not met. Please install the required tools.")
        sys.exit(1)
    
    # Install dependencies
    if not install_dependencies():
        print("\n❌ Failed to install dependencies.")
        sys.exit(1)
    
    # Start services
    if not start_services():
        print("\n❌ Failed to start Docker services.")
        sys.exit(1)
    
    # Wait for services
    if not wait_for_services():
        print("\n❌ Services failed to start properly.")
        print("Check Docker logs: docker-compose logs")
        sys.exit(1)
    
    # Initialize data
    if not initialize_data():
        print("\n❌ Failed to initialize Redis data.")
        sys.exit(1)
    
    # Show next steps
    show_next_steps()

if __name__ == "__main__":
    main() 