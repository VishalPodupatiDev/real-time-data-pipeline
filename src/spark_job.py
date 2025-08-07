#!/usr/bin/env python3
"""
PySpark Streaming Job for Real-time Data Pipeline
Reads from Kafka, enriches with Redis data, performs aggregations, 
detects anomalies, and writes to PostgreSQL
"""

import json
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.streaming import DataStreamWriter
import redis
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class RealTimePipeline:
    def __init__(self):
        self.spark = None
        self.redis_client = None
        self.setup_spark()
        self.setup_redis()
        
    def setup_spark(self):
        """Initialize Spark session with streaming configuration"""
        self.spark = SparkSession.builder \
            .appName("RealTimeDataPipeline") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.sql.streaming.minBatchesToRetain", "2") \
            .config("spark.sql.streaming.maxBatchesToRetainInMemory", "5") \
            .getOrCreate()
        
        # Set log level
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session initialized")
        
    def setup_redis(self):
        """Initialize Redis connection for data enrichment"""
        try:
            self.redis_client = redis.Redis(
                host='redis',
                port=6379,
                db=0,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5
            )
            # Test connection
            self.redis_client.ping()
            logger.info("Redis connection established")
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            self.redis_client = None
    
    def enrich_user_data(self, user_id):
        """Enrich user data from Redis cache"""
        try:
            if self.redis_client:
                user_data = self.redis_client.hgetall(f"user:{user_id}")
                if user_data:
                    return user_data.get('name', 'Unknown'), user_data.get('location', 'Unknown')
            return 'Unknown', 'Unknown'
        except Exception as e:
            logger.error(f"Redis enrichment error for user {user_id}: {e}")
            return 'Unknown', 'Unknown'
    
    def create_enrichment_udf(self):
        """Create UDF for user data enrichment"""
        def enrich_udf(user_id):
            name, location = self.enrich_user_data(user_id)
            return (name, location)
        
        return udf(enrich_udf, StructType([
            StructField("name", StringType(), True),
            StructField("location", StringType(), True)
        ]))
    
    def detect_anomaly(self, value, threshold=100):
        """Simple threshold-based anomaly detection"""
        return 1 if value > threshold else 0
    
    def create_anomaly_udf(self, threshold=100):
        """Create UDF for anomaly detection"""
        return udf(lambda value: self.detect_anomaly(value, threshold), IntegerType())
    
    def process_stream(self):
        """Main streaming processing logic"""
        # Define schema for incoming Kafka messages
        schema = StructType([
            StructField("user_id", IntegerType(), True),
            StructField("event_type", StringType(), True),
            StructField("value", DoubleType(), True),
            StructField("timestamp", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("page_url", StringType(), True)
        ])
        
        # Read from Kafka
        df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:29092") \
            .option("subscribe", "events") \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()
        
        # Parse JSON and apply schema
        parsed_df = df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")
        
        # Add timestamp column
        parsed_df = parsed_df.withColumn(
            "event_timestamp", 
            to_timestamp(col("timestamp"))
        )
        
        # Enrich with user data from Redis
        enrich_udf = self.create_enrichment_udf()
        enriched_df = parsed_df.withColumn(
            "user_info", 
            enrich_udf(col("user_id"))
        ).select(
            "*",
            col("user_info.name").alias("enriched_name"),
            col("user_info.location").alias("enriched_location")
        ).drop("user_info")
        
        # Detect anomalies
        anomaly_udf = self.create_anomaly_udf(threshold=100)
        processed_df = enriched_df.withColumn(
            "anomaly_flag", 
            anomaly_udf(col("value"))
        )
        
        # Add processing timestamp
        final_df = processed_df.withColumn(
            "processed_timestamp", 
            current_timestamp()
        )
        
        # Write to PostgreSQL
        query = final_df.writeStream \
            .foreachBatch(self.write_to_postgres) \
            .outputMode("append") \
            .trigger(processingTime='1 second') \
            .start()
        
        return query
    
    def write_to_postgres(self, batch_df, batch_id):
        """Write batch to PostgreSQL"""
        if batch_df.count() > 0:
            try:
                # Convert to pandas for easier PostgreSQL writing
                batch_df_pandas = batch_df.toPandas()
                
                # Write to PostgreSQL using JDBC
                batch_df.write \
                    .format("jdbc") \
                    .option("url", "jdbc:postgresql://postgres:5432/pipeline_db") \
                    .option("dbtable", "processed_events") \
                    .option("user", "pipeline_user") \
                    .option("password", "pipeline_pass") \
                    .option("driver", "org.postgresql.Driver") \
                    .mode("append") \
                    .save()
                
                logger.info(f"Batch {batch_id}: Wrote {batch_df.count()} records to PostgreSQL")
                
                # Log anomalies
                anomalies = batch_df.filter(col("anomaly_flag") == 1)
                if anomalies.count() > 0:
                    logger.warning(f"Batch {batch_id}: Found {anomalies.count()} anomalies")
                    
            except Exception as e:
                logger.error(f"Error writing batch {batch_id} to PostgreSQL: {e}")
    
    def run(self):
        """Run the streaming pipeline"""
        logger.info("Starting real-time data pipeline...")
        
        try:
            query = self.process_stream()
            
            # Wait for termination
            query.awaitTermination()
            
        except KeyboardInterrupt:
            logger.info("Pipeline stopped by user")
        except Exception as e:
            logger.error(f"Pipeline error: {e}")
        finally:
            if self.spark:
                self.spark.stop()
            if self.redis_client:
                self.redis_client.close()

def main():
    """Main function to run the pipeline"""
    pipeline = RealTimePipeline()
    pipeline.run()

if __name__ == "__main__":
    main() 