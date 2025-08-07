#!/usr/bin/env python3
"""
Local Pipeline Runner - No Docker Required
Simplified version that runs the pipeline components locally without Docker
"""

import subprocess
import time
import sys
import os
import signal
import logging
import json
import threading
from datetime import datetime
import sqlite3
import tempfile

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline_local.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class LocalPipelineRunner:
    def __init__(self):
        self.processes = {}
        self.running = False
        self.data_dir = "local_data"
        self.events_file = os.path.join(self.data_dir, "events.json")
        self.processed_file = os.path.join(self.data_dir, "processed_events.json")
        
        # Create data directory
        os.makedirs(self.data_dir, exist_ok=True)
        
    def setup_local_storage(self):
        """Set up local SQLite database and file storage"""
        logger.info("📁 Setting up local storage...")
        
        # Initialize SQLite database
        db_path = os.path.join(self.data_dir, "pipeline.db")
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        
        # Create tables
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS processed_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                event_type TEXT,
                value REAL,
                timestamp TEXT,
                session_id TEXT,
                page_url TEXT,
                user_name TEXT,
                user_email TEXT,
                anomaly_flag INTEGER DEFAULT 0,
                processed_timestamp TEXT
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS pipeline_metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                metric_name TEXT,
                metric_value REAL,
                timestamp TEXT
            )
        ''')
        
        conn.commit()
        conn.close()
        
        # Initialize empty events file
        if not os.path.exists(self.events_file):
            with open(self.events_file, 'w') as f:
                json.dump([], f)
        
        logger.info("✅ Local storage initialized")
        return True
    
    def start_local_producer(self):
        """Start a local producer that writes to file instead of Kafka"""
        logger.info("📤 Starting local data producer...")
        
        def producer_worker():
            import random
            from datetime import datetime
            
            event_count = 0
            while self.running:
                try:
                    # Generate event
                    event_types = ['click', 'purchase', 'view', 'scroll', 'search']
                    user_ids = list(range(1, 101))
                    
                    # Generate some anomalies (high values)
                    if random.random() < 0.05:  # 5% chance of anomaly
                        value = random.uniform(100, 500)
                    else:
                        value = random.uniform(1, 50)
                    
                    event = {
                        'user_id': random.choice(user_ids),
                        'event_type': random.choice(event_types),
                        'value': round(value, 2),
                        'timestamp': datetime.now().isoformat(),
                        'session_id': f"session_{random.randint(1000, 9999)}",
                        'page_url': f"https://example.com/page/{random.randint(1, 10)}"
                    }
                    
                    # Write to file
                    with open(self.events_file, 'r') as f:
                        events = json.load(f)
                    
                    events.append(event)
                    
                    with open(self.events_file, 'w') as f:
                        json.dump(events, f, indent=2)
                    
                    event_count += 1
                    logger.info(f"📤 Generated event {event_count}: {event['event_type']} by user {event['user_id']}")
                    
                    # Log anomalies
                    if event['value'] > 100:
                        logger.warning(f"🚨 ANOMALY DETECTED: High value event - {event}")
                    
                    time.sleep(0.5)  # Generate event every 0.5 seconds
                    
                except Exception as e:
                    logger.error(f"❌ Producer error: {e}")
                    time.sleep(1)
        
        producer_thread = threading.Thread(target=producer_worker, daemon=True)
        producer_thread.start()
        self.processes['producer'] = producer_thread
        
        logger.info("✅ Local producer started")
        return True
    
    def start_local_processor(self):
        """Start a local processor that reads from file and processes events"""
        logger.info("⚡ Starting local event processor...")
        
        def processor_worker():
            # Mock user data for enrichment
            user_data = {
                i: {
                    'name': f'User_{i}',
                    'email': f'user{i}@example.com',
                    'premium': i % 5 == 0  # Every 5th user is premium
                } for i in range(1, 101)
            }
            
            processed_count = 0
            last_processed_index = 0
            
            while self.running:
                try:
                    # Read events from file
                    with open(self.events_file, 'r') as f:
                        events = json.load(f)
                    
                    # Process new events
                    for i in range(last_processed_index, len(events)):
                        event = events[i]
                        
                        # Enrich with user data
                        user_id = event['user_id']
                        user_info = user_data.get(user_id, {'name': 'Unknown', 'email': 'unknown@example.com'})
                        
                        # Check for anomalies
                        anomaly_flag = 1 if event['value'] > 100 else 0
                        
                        # Create processed event
                        processed_event = {
                            'user_id': user_id,
                            'event_type': event['event_type'],
                            'value': event['value'],
                            'timestamp': event['timestamp'],
                            'session_id': event['session_id'],
                            'page_url': event['page_url'],
                            'user_name': user_info['name'],
                            'user_email': user_info['email'],
                            'anomaly_flag': anomaly_flag,
                            'processed_timestamp': datetime.now().isoformat()
                        }
                        
                        # Store in SQLite
                        db_path = os.path.join(self.data_dir, "pipeline.db")
                        conn = sqlite3.connect(db_path)
                        cursor = conn.cursor()
                        
                        cursor.execute('''
                            INSERT INTO processed_events 
                            (user_id, event_type, value, timestamp, session_id, page_url, 
                             user_name, user_email, anomaly_flag, processed_timestamp)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ''', (
                            processed_event['user_id'],
                            processed_event['event_type'],
                            processed_event['value'],
                            processed_event['timestamp'],
                            processed_event['session_id'],
                            processed_event['page_url'],
                            processed_event['user_name'],
                            processed_event['user_email'],
                            processed_event['anomaly_flag'],
                            processed_event['processed_timestamp']
                        ))
                        
                        # Update metrics
                        cursor.execute('''
                            INSERT INTO pipeline_metrics (metric_name, metric_value, timestamp)
                            VALUES (?, ?, ?)
                        ''', ('total_events', processed_count + 1, datetime.now().isoformat()))
                        
                        if anomaly_flag:
                            cursor.execute('''
                                INSERT INTO pipeline_metrics (metric_name, metric_value, timestamp)
                                VALUES (?, ?, ?)
                            ''', ('anomaly_count', 1, datetime.now().isoformat()))
                        
                        conn.commit()
                        conn.close()
                        
                        processed_count += 1
                        logger.info(f"⚡ Processed event {processed_count}: {event['event_type']} by {user_info['name']}")
                        
                        if anomaly_flag:
                            logger.warning(f"🚨 Processed ANOMALY: {processed_event}")
                    
                    last_processed_index = len(events)
                    time.sleep(1)  # Check for new events every second
                    
                except Exception as e:
                    logger.error(f"❌ Processor error: {e}")
                    time.sleep(1)
        
        processor_thread = threading.Thread(target=processor_worker, daemon=True)
        processor_thread.start()
        self.processes['processor'] = processor_thread
        
        logger.info("✅ Local processor started")
        return True
    
    def start_local_dashboard(self):
        """Start a simple local dashboard using Streamlit"""
        logger.info("📊 Starting local dashboard...")
        
        # Create a simple dashboard script
        dashboard_script = '''
import streamlit as st
import sqlite3
import pandas as pd
import plotly.express as px
from datetime import datetime, timedelta

st.set_page_config(page_title="Real-time Pipeline Dashboard", layout="wide")

st.title("🚀 Real-time Data Pipeline Dashboard")
st.markdown("---")

# Connect to database
db_path = "local_data/pipeline.db"
conn = sqlite3.connect(db_path)

# Get recent events
query = """
SELECT * FROM processed_events 
ORDER BY processed_timestamp DESC 
LIMIT 100
"""
df = pd.read_sql_query(query, conn)

if not df.empty:
    # Convert timestamp columns
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df['processed_timestamp'] = pd.to_datetime(df['processed_timestamp'])
    
    # Metrics
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Total Events", len(df))
    
    with col2:
        st.metric("Anomalies", df['anomaly_flag'].sum())
    
    with col3:
        st.metric("Avg Value", f"${df['value'].mean():.2f}")
    
    with col4:
        st.metric("Unique Users", df['user_id'].nunique())
    
    # Charts
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Event Types Distribution")
        event_counts = df['event_type'].value_counts()
        fig = px.pie(values=event_counts.values, names=event_counts.index)
        st.plotly_chart(fig, use_container_width=True)
    
    with col2:
        st.subheader("Value Distribution")
        fig = px.histogram(df, x='value', nbins=20)
        st.plotly_chart(fig, use_container_width=True)
    
    # Recent events table
    st.subheader("Recent Events")
    st.dataframe(df[['user_name', 'event_type', 'value', 'anomaly_flag', 'processed_timestamp']].head(10))
    
    # Anomalies
    if df['anomaly_flag'].sum() > 0:
        st.subheader("🚨 Recent Anomalies")
        anomalies = df[df['anomaly_flag'] == 1]
        st.dataframe(anomalies[['user_name', 'event_type', 'value', 'processed_timestamp']].head(5))
else:
    st.info("No events processed yet. The pipeline is starting up...")

conn.close()
'''
        
        # Write dashboard script to file
        dashboard_file = os.path.join(self.data_dir, "dashboard.py")
        with open(dashboard_file, 'w') as f:
            f.write(dashboard_script)
        
        # Start Streamlit
        try:
            process = subprocess.Popen(
                [sys.executable, '-m', 'streamlit', 'run', dashboard_file, '--server.port', '8501'],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True
            )
            
            self.processes['dashboard'] = process
            logger.info("✅ Dashboard started")
            logger.info("🌐 Dashboard available at: http://localhost:8501")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to start dashboard: {e}")
            return False
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"🛑 Received signal {signum}, shutting down...")
        self.running = False
        self.stop_processes()
        sys.exit(0)
    
    def stop_processes(self):
        """Stop all running processes"""
        logger.info("🛑 Stopping all processes...")
        
        for name, process in self.processes.items():
            try:
                if hasattr(process, 'terminate'):
                    process.terminate()
                    process.wait(timeout=10)
                logger.info(f"✅ Stopped {name} process")
            except Exception as e:
                logger.error(f"❌ Error stopping {name} process: {e}")
        
        self.processes.clear()
    
    def run_pipeline(self):
        """Run the complete local pipeline"""
        logger.info("🚀 Starting Local Real-time Data Pipeline")
        logger.info("=" * 50)
        logger.info("📝 This is a simplified version without Docker")
        logger.info("📁 Data will be stored locally in 'local_data' directory")
        logger.info("=" * 50)
        
        # Set up signal handlers
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
        
        try:
            # Step 1: Set up local storage
            if not self.setup_local_storage():
                logger.error("❌ Failed to set up local storage")
                return False
            
            # Step 2: Start producer
            if not self.start_local_producer():
                logger.error("❌ Failed to start producer")
                return False
            
            # Step 3: Start processor
            if not self.start_local_processor():
                logger.error("❌ Failed to start processor")
                return False
            
            # Step 4: Start dashboard
            try:
                self.start_local_dashboard()
            except Exception as e:
                logger.warning(f"⚠️ Dashboard not available: {e}")
            
            # Step 5: Keep running
            self.running = True
            logger.info("✅ Pipeline is running! Press Ctrl+C to stop.")
            
            while self.running:
                time.sleep(1)
                
        except KeyboardInterrupt:
            logger.info("🛑 Pipeline stopped by user")
        except Exception as e:
            logger.error(f"❌ Pipeline error: {e}")
        finally:
            self.stop_processes()
            logger.info("✅ Pipeline shutdown complete")

def main():
    """Main function"""
    runner = LocalPipelineRunner()
    runner.run_pipeline()

if __name__ == "__main__":
    main()
