#!/usr/bin/env python3
"""
Simple Pipeline Demo
Demonstrates the real-time data pipeline components working together
"""

import json
import time
import logging
from kafka import KafkaConsumer
import redis
import psycopg2
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class SimplePipelineDemo:
    def __init__(self):
        self.setup_connections()
        
    def setup_connections(self):
        """Setup connections to Kafka, Redis, and PostgreSQL"""
        try:
            # Kafka Consumer
            self.consumer = KafkaConsumer(
                'events',
                bootstrap_servers=['localhost:9092'],
                auto_offset_reset='earliest',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                group_id='demo_group'
            )
            logger.info("Connected to Kafka")
            
            # Redis connection
            self.redis_client = redis.Redis(
                host='localhost',
                port=6379,
                db=0,
                decode_responses=True
            )
            self.redis_client.ping()
            logger.info("Connected to Redis")
            
            # PostgreSQL connection
            self.postgres_conn = psycopg2.connect(
                host='localhost',
                port=5432,
                database='pipeline_db',
                user='pipeline_user',
                password='pipeline_pass'
            )
            logger.info("Connected to PostgreSQL")
            
        except Exception as e:
            logger.error(f"Connection error: {e}")
            raise
    
    def enrich_user_data(self, user_id):
        """Enrich user data from Redis"""
        try:
            user_data = self.redis_client.hgetall(f"user:{user_id}")
            if user_data:
                return user_data.get('name', 'Unknown'), user_data.get('location', 'Unknown')
            return 'Unknown', 'Unknown'
        except Exception as e:
            logger.error(f"Redis enrichment error: {e}")
            return 'Unknown', 'Unknown'
    
    def detect_anomaly(self, value, threshold=100):
        """Simple anomaly detection"""
        return 1 if value > threshold else 0
    
    def write_to_postgres(self, event, enriched_data, anomaly_flag):
        """Write processed event to PostgreSQL"""
        try:
            cursor = self.postgres_conn.cursor()
            
            query = """
            INSERT INTO processed_events 
            (user_id, event_type, value, event_timestamp, enriched_name, enriched_location, anomaly_flag, processed_timestamp)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """
            
            cursor.execute(query, (
                event['user_id'],
                event['event_type'],
                event['value'],
                event['timestamp'],
                enriched_data[0],  # name
                enriched_data[1],  # location
                anomaly_flag,
                datetime.now()
            ))
            
            self.postgres_conn.commit()
            cursor.close()
            logger.info(f"Processed event for user {event['user_id']}")
            
        except Exception as e:
            logger.error(f"PostgreSQL write error: {e}")
    
    def run_demo(self, max_events=10):
        """Run the pipeline demo"""
        logger.info(f"Starting pipeline demo - will process up to {max_events} events")
        
        event_count = 0
        
        try:
            for message in self.consumer:
                if event_count >= max_events:
                    break
                
                event = message.value
                logger.info(f"Processing event: {event}")
                
                # Enrich with Redis data
                enriched_data = self.enrich_user_data(event['user_id'])
                logger.info(f"Enriched data: {enriched_data}")
                
                # Detect anomalies
                anomaly_flag = self.detect_anomaly(event['value'])
                if anomaly_flag:
                    logger.warning(f"ANOMALY DETECTED: High value event - {event}")
                
                # Write to PostgreSQL
                self.write_to_postgres(event, enriched_data, anomaly_flag)
                
                event_count += 1
                logger.info(f"Processed {event_count} events")
                
        except KeyboardInterrupt:
            logger.info("Demo stopped by user")
        except Exception as e:
            logger.error(f"Demo error: {e}")
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Cleanup connections"""
        try:
            self.consumer.close()
            self.redis_client.close()
            self.postgres_conn.close()
            logger.info("Connections closed")
        except Exception as e:
            logger.error(f"Cleanup error: {e}")

def main():
    demo = SimplePipelineDemo()
    demo.run_demo()

if __name__ == "__main__":
    main()
