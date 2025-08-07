#!/usr/bin/env python3
"""
Pipeline Runner Script
Convenience script to run the entire real-time data pipeline
"""

import subprocess
import time
import sys
import os
import signal
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class PipelineRunner:
    def __init__(self):
        self.processes = {}
        self.running = False
        
    def check_docker_services(self):
        """Check if Docker services are running"""
        try:
            result = subprocess.run(
                ['docker-compose', 'ps'],
                capture_output=True,
                text=True,
                check=True
            )
            
            # Check if all services are up
            if 'Up' in result.stdout and 'Down' not in result.stdout:
                logger.info("✅ All Docker services are running")
                return True
            else:
                logger.error("❌ Some Docker services are not running")
                return False
                
        except subprocess.CalledProcessError as e:
            logger.error(f"❌ Failed to check Docker services: {e}")
            return False
        except FileNotFoundError:
            logger.error("❌ Docker Compose not found. Please install Docker and Docker Compose.")
            return False
    
    def start_docker_services(self):
        """Start Docker services"""
        logger.info("🚀 Starting Docker services...")
        try:
            subprocess.run(
                ['docker-compose', 'up', '-d'],
                check=True,
                capture_output=True
            )
            logger.info("✅ Docker services started successfully")
            return True
        except subprocess.CalledProcessError as e:
            logger.error(f"❌ Failed to start Docker services: {e}")
            return False
    
    def wait_for_services(self, timeout=120):
        """Wait for services to be ready"""
        logger.info("⏳ Waiting for services to be ready...")
        
        services = ['kafka', 'redis', 'postgres', 'spark-master']
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            all_ready = True
            
            for service in services:
                try:
                    result = subprocess.run(
                        ['docker', 'exec', service, 'echo', 'ready'],
                        capture_output=True,
                        timeout=5
                    )
                    if result.returncode != 0:
                        all_ready = False
                        break
                except (subprocess.TimeoutExpired, subprocess.CalledProcessError):
                    all_ready = False
                    break
            
            if all_ready:
                logger.info("✅ All services are ready!")
                return True
            
            time.sleep(5)
            logger.info("⏳ Still waiting for services...")
        
        logger.error("❌ Timeout waiting for services to be ready")
        return False
    
    def initialize_redis(self):
        """Initialize Redis with sample data"""
        logger.info("📊 Initializing Redis with sample data...")
        try:
            result = subprocess.run(
                [sys.executable, 'src/init_redis.py'],
                check=True,
                capture_output=True,
                text=True
            )
            logger.info("✅ Redis initialized successfully")
            return True
        except subprocess.CalledProcessError as e:
            logger.error(f"❌ Failed to initialize Redis: {e}")
            logger.error(f"Error output: {e.stderr}")
            return False
    
    def start_spark_job(self):
        """Start the Spark streaming job"""
        logger.info("⚡ Starting Spark streaming job...")
        try:
            cmd = [
                'docker', 'exec', 'spark-master', 'spark-submit',
                '--master', 'spark://spark-master:7077',
                '--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3',
                '--conf', 'spark.sql.streaming.checkpointLocation=/tmp/checkpoint',
                '/opt/bitnami/spark/src/spark_job.py'
            ]
            
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True
            )
            
            self.processes['spark'] = process
            logger.info("✅ Spark job started (PID: {})".format(process.pid))
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to start Spark job: {e}")
            return False
    
    def start_producer(self):
        """Start the data producer"""
        logger.info("📤 Starting data producer...")
        try:
            process = subprocess.Popen(
                [sys.executable, 'src/producer.py'],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True
            )
            
            self.processes['producer'] = process
            logger.info("✅ Producer started (PID: {})".format(process.pid))
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to start producer: {e}")
            return False
    
    def start_dashboard(self):
        """Start the Streamlit dashboard"""
        logger.info("📊 Starting dashboard...")
        try:
            process = subprocess.Popen(
                [sys.executable, '-m', 'streamlit', 'run', 'src/dashboard.py', '--server.port', '8501'],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True
            )
            
            self.processes['dashboard'] = process
            logger.info("✅ Dashboard started (PID: {})".format(process.pid))
            logger.info("🌐 Dashboard available at: http://localhost:8501")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to start dashboard: {e}")
            return False
    
    def monitor_processes(self):
        """Monitor running processes"""
        logger.info("👀 Monitoring pipeline processes...")
        
        while self.running:
            for name, process in self.processes.items():
                if process.poll() is not None:
                    logger.warning(f"⚠️ Process {name} (PID: {process.pid}) has stopped")
                    # Restart the process
                    if name == 'spark':
                        self.start_spark_job()
                    elif name == 'producer':
                        self.start_producer()
                    elif name == 'dashboard':
                        self.start_dashboard()
            
            time.sleep(10)
    
    def stop_processes(self):
        """Stop all running processes"""
        logger.info("🛑 Stopping all processes...")
        
        for name, process in self.processes.items():
            try:
                process.terminate()
                process.wait(timeout=10)
                logger.info(f"✅ Stopped {name} process")
            except subprocess.TimeoutExpired:
                process.kill()
                logger.warning(f"⚠️ Force killed {name} process")
            except Exception as e:
                logger.error(f"❌ Error stopping {name} process: {e}")
        
        self.processes.clear()
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"🛑 Received signal {signum}, shutting down...")
        self.running = False
        self.stop_processes()
        sys.exit(0)
    
    def run_pipeline(self):
        """Run the complete pipeline"""
        logger.info("🚀 Starting Real-time Data Pipeline")
        logger.info("=" * 50)
        
        # Set up signal handlers
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        
        try:
            # Step 1: Check/Start Docker services
            if not self.check_docker_services():
                if not self.start_docker_services():
                    logger.error("❌ Failed to start Docker services")
                    return False
            
            # Step 2: Wait for services to be ready
            if not self.wait_for_services():
                logger.error("❌ Services failed to start properly")
                return False
            
            # Step 3: Initialize Redis
            if not self.initialize_redis():
                logger.error("❌ Failed to initialize Redis")
                return False
            
            # Step 4: Start Spark job
            if not self.start_spark_job():
                logger.error("❌ Failed to start Spark job")
                return False
            
            # Wait a bit for Spark to initialize
            time.sleep(10)
            
            # Step 5: Start producer
            if not self.start_producer():
                logger.error("❌ Failed to start producer")
                return False
            
            # Step 6: Start dashboard (optional)
            try:
                self.start_dashboard()
            except Exception as e:
                logger.warning(f"⚠️ Dashboard not available: {e}")
            
            # Step 7: Monitor processes
            self.running = True
            self.monitor_processes()
            
        except KeyboardInterrupt:
            logger.info("🛑 Pipeline stopped by user")
        except Exception as e:
            logger.error(f"❌ Pipeline error: {e}")
        finally:
            self.stop_processes()
            logger.info("✅ Pipeline shutdown complete")

def main():
    """Main function"""
    runner = PipelineRunner()
    runner.run_pipeline()

if __name__ == "__main__":
    main() 