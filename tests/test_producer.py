#!/usr/bin/env python3
"""
Test suite for the Kafka Producer
"""

import pytest
import json
from unittest.mock import Mock, patch
from src.producer import EventProducer

class TestEventProducer:
    """Test cases for EventProducer class"""
    
    def test_generate_event(self):
        """Test event generation"""
        producer = EventProducer()
        event = producer.generate_event()
        
        # Check required fields
        assert 'user_id' in event
        assert 'event_type' in event
        assert 'value' in event
        assert 'timestamp' in event
        assert 'session_id' in event
        assert 'page_url' in event
        
        # Check data types
        assert isinstance(event['user_id'], int)
        assert isinstance(event['event_type'], str)
        assert isinstance(event['value'], float)
        assert isinstance(event['timestamp'], str)
        assert isinstance(event['session_id'], str)
        assert isinstance(event['page_url'], str)
        
        # Check value ranges
        assert 1 <= event['user_id'] <= 100
        assert event['event_type'] in ['click', 'purchase', 'view', 'scroll', 'search']
        assert event['value'] > 0
        
    def test_anomaly_generation(self):
        """Test that anomalies are generated occasionally"""
        producer = EventProducer()
        anomalies = 0
        total_events = 1000
        
        for _ in range(total_events):
            event = producer.generate_event()
            if event['value'] > 100:  # Anomaly threshold
                anomalies += 1
        
        # Should have some anomalies (around 5%)
        assert anomalies > 0
        assert anomalies < total_events * 0.1  # Less than 10%
    
    @patch('kafka.KafkaProducer')
    def test_send_event_success(self, mock_kafka_producer):
        """Test successful event sending"""
        mock_producer = Mock()
        mock_kafka_producer.return_value = mock_producer
        
        producer = EventProducer()
        event = producer.generate_event()
        
        # Mock successful send
        mock_future = Mock()
        mock_future.get.return_value = Mock(topic='events', partition=0, offset=123)
        mock_producer.send.return_value = mock_future
        
        result = producer.send_event(event)
        
        assert result is True
        mock_producer.send.assert_called_once()
        assert producer.event_count == 1
    
    @patch('kafka.KafkaProducer')
    def test_send_event_failure(self, mock_kafka_producer):
        """Test event sending failure"""
        mock_producer = Mock()
        mock_kafka_producer.return_value = mock_producer
        
        producer = EventProducer()
        event = producer.generate_event()
        
        # Mock failed send
        mock_producer.send.side_effect = Exception("Kafka error")
        
        result = producer.send_event(event)
        
        assert result is False
        assert producer.event_count == 0
    
    def test_producer_initialization(self):
        """Test producer initialization"""
        producer = EventProducer(
            bootstrap_servers='localhost:9092',
            topic='test_events'
        )
        
        assert producer.topic == 'test_events'
        assert producer.event_count == 0

if __name__ == "__main__":
    pytest.main([__file__]) 