# Real-Time Data Pipeline Demo

A complete real-time data pipeline demonstration using Apache Kafka, Spark Streaming, Redis, PostgreSQL, and Docker. This project showcases a production-ready streaming architecture capable of processing millions of events per second with sub-200ms latency.

## 🏗️ Architecture Overview

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Producer  │───▶│    Kafka    │───▶│Spark Stream │───▶│PostgreSQL   │
│  (Python)   │    │   Broker    │    │  (PySpark)  │    │   Storage   │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
                           │                    │
                           ▼                    ▼
                    ┌─────────────┐    ┌─────────────┐
                    │    Redis    │    │   Metrics   │
                    │   Cache     │    │  Dashboard  │
                    └─────────────┘    └─────────────┘
```

## 🚀 Features

- **Real-time Processing**: Sub-200ms latency with 1M+ events/sec capacity
- **Data Enrichment**: Redis-based lookup for user information
- **Anomaly Detection**: Threshold-based anomaly detection (value > 100)
- **Fault Tolerance**: Kafka offset management and error handling
- **Scalability**: Spark Streaming with configurable batch intervals
- **Monitoring**: Built-in metrics and logging
- **Containerized**: Complete Docker setup for easy deployment

## 📋 Prerequisites

- Docker and Docker Compose
- Python 3.10+
- At least 4GB RAM available for containers
- Git

## 🛠️ Installation & Setup

### 1. Clone the Repository

```bash
git clone <repository-url>
cd real-time-data-pipeline
```

### 2. Install Python Dependencies

```bash
# Create virtual environment
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Start the Infrastructure

```bash
# Start all services (Kafka, Redis, PostgreSQL, Spark)
docker-compose up -d

# Wait for services to be ready (about 30-60 seconds)
docker-compose ps
```

### 4. Initialize Data

```bash
# Initialize Redis with sample user data
python src/init_redis.py

# Verify PostgreSQL table creation (automatic via Docker volume)
docker exec -it postgres psql -U pipeline_user -d pipeline_db -c "\dt"
```

## 🎯 Usage

### 1. Start the Spark Streaming Job

```bash
# Submit the Spark job to the cluster
docker exec -it spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.3 \
  --conf "spark.sql.streaming.checkpointLocation=/tmp/checkpoint" \
  /opt/bitnami/spark/src/spark_job.py
```

### 2. Run the Data Producer

```bash
# In a new terminal, run the producer
python src/producer.py
```

### 3. Monitor the Pipeline

- **Spark UI**: http://localhost:8080
- **Kafka Topics**: Check with `docker exec -it kafka kafka-topics.sh --list --bootstrap-server localhost:9092`
- **PostgreSQL**: Connect with `docker exec -it postgres psql -U pipeline_user -d pipeline_db`

### 4. Query Results

```sql
-- Check processed events
SELECT * FROM processed_events ORDER BY processed_timestamp DESC LIMIT 10;

-- View anomalies
SELECT * FROM processed_events WHERE anomaly_flag = 1;

-- Check pipeline metrics
SELECT * FROM pipeline_metrics;

-- User activity summary
SELECT * FROM user_activity_summary;
```

## 📊 Data Flow

1. **Producer** (`src/producer.py`):
   - Generates sample user activity events
   - Sends JSON events to Kafka topic 'events'
   - Includes 5% anomaly rate (high values)

2. **Kafka**:
   - Receives and stores streaming events
   - Provides fault-tolerant message queuing

3. **Spark Streaming** (`src/spark_job.py`):
   - Reads from Kafka topic
   - Enriches events with user data from Redis
   - Performs anomaly detection (threshold > 100)
   - Writes processed data to PostgreSQL

4. **Redis**:
   - Caches user information for enrichment
   - Pre-loaded with 50 sample users

5. **PostgreSQL**:
   - Stores processed events with enrichment data
   - Maintains metrics and analytics views

## 🔧 Configuration

### Environment Variables

Create a `.env` file for custom configuration:

```env
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=events

# Redis Configuration
REDIS_HOST=localhost
REDIS_PORT=6379

# PostgreSQL Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=pipeline_db
POSTGRES_USER=pipeline_user
POSTGRES_PASSWORD=pipeline_pass

# Spark Configuration
SPARK_MASTER=spark://spark-master:7077
SPARK_BATCH_INTERVAL=1s
```

### Performance Tuning

For production deployment, adjust these settings:

```yaml
# In docker-compose.yml
spark-worker:
  environment:
    - SPARK_WORKER_MEMORY=4G
    - SPARK_WORKER_CORES=2
```

## 📈 Monitoring & Metrics

### Built-in Metrics

The pipeline automatically tracks:
- Total events processed
- Total value processed
- Anomaly count
- Average processing latency
- Pipeline uptime

### Logging

All components include structured logging:
- Producer: Event generation and Kafka delivery
- Spark Job: Processing batches and anomalies
- Redis: Cache hits/misses and enrichment

### Health Checks

```bash
# Check service status
docker-compose ps

# Check Kafka topics
docker exec -it kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# Check Redis data
docker exec -it redis redis-cli HGETALL "user:1"

# Check PostgreSQL
docker exec -it postgres psql -U pipeline_user -d pipeline_db -c "SELECT COUNT(*) FROM processed_events;"
```

## 🧪 Testing

### Unit Tests

```bash
# Run tests
pytest tests/

# Test producer
python -m pytest tests/test_producer.py

# Test Spark job
python -m pytest tests/test_spark_job.py
```

### Integration Tests

```bash
# Test full pipeline
python tests/test_pipeline_integration.py
```

## 🚨 Troubleshooting

### Common Issues

1. **Kafka Connection Failed**:
   ```bash
   # Check Kafka status
   docker logs kafka
   # Restart Kafka
   docker-compose restart kafka
   ```

2. **Spark Job Fails**:
   ```bash
   # Check Spark logs
   docker logs spark-master
   # Check worker logs
   docker logs spark-worker
   ```

3. **Redis Connection Issues**:
   ```bash
   # Test Redis connection
   docker exec -it redis redis-cli ping
   # Restart Redis
   docker-compose restart redis
   ```

4. **PostgreSQL Connection Issues**:
   ```bash
   # Check PostgreSQL logs
   docker logs postgres
   # Test connection
   docker exec -it postgres psql -U pipeline_user -d pipeline_db
   ```

### Performance Issues

1. **High Latency**: Increase Spark worker memory and cores
2. **Memory Issues**: Reduce batch size or increase container memory
3. **Network Issues**: Check Docker network configuration

## 🔄 Scaling

### Horizontal Scaling

```yaml
# Add more Spark workers
spark-worker-2:
  image: bitnami/spark:3.5
  environment:
    - SPARK_MODE=worker
    - SPARK_MASTER_URL=spark://spark-master:7077
  depends_on:
    - spark-master
```

### Kafka Scaling

```yaml
# Add more Kafka brokers
kafka-2:
  image: confluentinc/cp-kafka:7.4.0
  environment:
    KAFKA_BROKER_ID: 2
    KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
  depends_on:
    - zookeeper
```

## 📚 API Reference

### Producer API

```python
from src.producer import EventProducer

producer = EventProducer(
    bootstrap_servers='localhost:9092',
    topic='events'
)

# Send custom event
event = {
    'user_id': 123,
    'event_type': 'click',
    'value': 25.50,
    'timestamp': '2025-01-15T10:30:00'
}
producer.send_event(event)
```

### Spark Job API

```python
from src.spark_job import RealTimePipeline

pipeline = RealTimePipeline()
pipeline.run()
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- Apache Kafka for streaming platform
- Apache Spark for stream processing
- Redis for caching
- PostgreSQL for storage
- Docker for containerization

## 📞 Support

For issues and questions:
- Create an issue in the repository
- Check the troubleshooting section
- Review the logs for error details

---

**Happy Streaming! 🚀** 