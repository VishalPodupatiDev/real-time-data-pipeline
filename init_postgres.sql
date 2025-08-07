-- PostgreSQL Initialization Script
-- Creates the table for storing processed events from the real-time pipeline

-- Create the database if it doesn't exist (this is handled by Docker environment)
-- CREATE DATABASE pipeline_db;

-- Connect to the database
\c pipeline_db;

-- Create the processed_events table
CREATE TABLE IF NOT EXISTS processed_events (
    id SERIAL PRIMARY KEY,
    user_id INTEGER NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    value DECIMAL(10,2) NOT NULL,
    enriched_name VARCHAR(100),
    enriched_location VARCHAR(100),
    anomaly_flag INTEGER DEFAULT 0,
    event_timestamp TIMESTAMP,
    processed_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    session_id VARCHAR(50),
    page_url VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_processed_events_user_id ON processed_events(user_id);
CREATE INDEX IF NOT EXISTS idx_processed_events_event_type ON processed_events(event_type);
CREATE INDEX IF NOT EXISTS idx_processed_events_anomaly_flag ON processed_events(anomaly_flag);
CREATE INDEX IF NOT EXISTS idx_processed_events_timestamp ON processed_events(event_timestamp);
CREATE INDEX IF NOT EXISTS idx_processed_events_processed_timestamp ON processed_events(processed_timestamp);

-- Create a table for storing pipeline metrics
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id SERIAL PRIMARY KEY,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(15,2) NOT NULL,
    metric_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    description TEXT
);

-- Create indexes for metrics table
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_name ON pipeline_metrics(metric_name);
CREATE INDEX IF NOT EXISTS idx_pipeline_metrics_timestamp ON pipeline_metrics(metric_timestamp);

-- Insert initial metrics
INSERT INTO pipeline_metrics (metric_name, metric_value, description) VALUES
('total_events_processed', 0, 'Total number of events processed by the pipeline'),
('total_value_processed', 0.0, 'Total value of all processed events'),
('anomaly_count', 0, 'Total number of anomalies detected'),
('pipeline_uptime_seconds', 0, 'Pipeline uptime in seconds'),
('avg_processing_latency_ms', 0, 'Average processing latency in milliseconds');

-- Create a view for anomaly analysis
CREATE OR REPLACE VIEW anomaly_analysis AS
SELECT 
    user_id,
    enriched_name,
    enriched_location,
    COUNT(*) as anomaly_count,
    AVG(value) as avg_anomaly_value,
    MAX(value) as max_anomaly_value,
    MIN(event_timestamp) as first_anomaly,
    MAX(event_timestamp) as last_anomaly
FROM processed_events 
WHERE anomaly_flag = 1
GROUP BY user_id, enriched_name, enriched_location
ORDER BY anomaly_count DESC;

-- Create a view for user activity summary
CREATE OR REPLACE VIEW user_activity_summary AS
SELECT 
    user_id,
    enriched_name,
    enriched_location,
    COUNT(*) as total_events,
    SUM(value) as total_value,
    AVG(value) as avg_value,
    COUNT(CASE WHEN anomaly_flag = 1 THEN 1 END) as anomaly_count,
    MIN(event_timestamp) as first_event,
    MAX(event_timestamp) as last_event
FROM processed_events 
GROUP BY user_id, enriched_name, enriched_location
ORDER BY total_value DESC;

-- Create a function to update metrics
CREATE OR REPLACE FUNCTION update_pipeline_metrics()
RETURNS void AS $$
BEGIN
    -- Update total events processed
    UPDATE pipeline_metrics 
    SET metric_value = (SELECT COUNT(*) FROM processed_events),
        metric_timestamp = CURRENT_TIMESTAMP
    WHERE metric_name = 'total_events_processed';
    
    -- Update total value processed
    UPDATE pipeline_metrics 
    SET metric_value = (SELECT COALESCE(SUM(value), 0) FROM processed_events),
        metric_timestamp = CURRENT_TIMESTAMP
    WHERE metric_name = 'total_value_processed';
    
    -- Update anomaly count
    UPDATE pipeline_metrics 
    SET metric_value = (SELECT COUNT(*) FROM processed_events WHERE anomaly_flag = 1),
        metric_timestamp = CURRENT_TIMESTAMP
    WHERE metric_name = 'anomaly_count';
    
    -- Update average processing latency (simplified calculation)
    UPDATE pipeline_metrics 
    SET metric_value = (SELECT AVG(EXTRACT(EPOCH FROM (processed_timestamp - event_timestamp)) * 1000) FROM processed_events),
        metric_timestamp = CURRENT_TIMESTAMP
    WHERE metric_name = 'avg_processing_latency_ms';
END;
$$ LANGUAGE plpgsql;

-- Grant permissions to the pipeline user
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO pipeline_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO pipeline_user;
GRANT EXECUTE ON FUNCTION update_pipeline_metrics() TO pipeline_user;

-- Create a trigger to automatically update metrics when new events are inserted
CREATE OR REPLACE FUNCTION trigger_update_metrics()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM update_pipeline_metrics();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER update_metrics_trigger
    AFTER INSERT ON processed_events
    FOR EACH ROW
    EXECUTE FUNCTION trigger_update_metrics();

-- Display table structure
\d processed_events;

-- Display initial metrics
SELECT * FROM pipeline_metrics; 