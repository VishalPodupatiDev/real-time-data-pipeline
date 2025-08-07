#!/usr/bin/env python3
"""
Kafka Producer for Real-time Data Pipeline Demo
Generates sample user activity events and sends them to Kafka topic 'events'
"""

import json
import time
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class EventProducer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='events'):
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None,
            acks='all',
            retries=3
        )
        self.event_count = 0
        
    def generate_event(self):
        """Generate a sample user activity event"""
        event_types = ['click', 'purchase', 'view', 'scroll', 'search']
        user_ids = list(range(1, 101))  # 100 users
        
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
        
        return event
    
    def send_event(self, event):
        """Send event to Kafka topic"""
        try:
            future = self.producer.send(
                self.topic,
                key=event['user_id'],
                value=event
            )
            record_metadata = future.get(timeout=10)
            self.event_count += 1
            logger.info(f"Event {self.event_count} sent to {record_metadata.topic} "
                       f"[partition: {record_metadata.partition}, "
                       f"offset: {record_metadata.offset}]")
            return True
        except KafkaError as e:
            logger.error(f"Failed to send event: {e}")
            return False
    
    def run(self, num_events=50, delay=0.1):
        """Run the producer for specified number of events"""
        logger.info(f"Starting producer - will send {num_events} events with {delay}s delay")
        
        try:
            for i in range(num_events):
                event = self.generate_event()
                success = self.send_event(event)
                
                if success:
                    # Log anomalies for monitoring
                    if event['value'] > 100:
                        logger.warning(f"ANOMALY DETECTED: High value event - {event}")
                
                time.sleep(delay)
                
        except KeyboardInterrupt:
            logger.info("Producer stopped by user")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info(f"Producer finished - sent {self.event_count} events")

def main():
    """Main function to run the producer"""
    producer = EventProducer()
    producer.run(num_events=50, delay=0.1)

if __name__ == "__main__":
    main() 