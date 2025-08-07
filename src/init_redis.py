#!/usr/bin/env python3
"""
Redis Initialization Script
Pre-loads sample user data for data enrichment in the pipeline
"""

import redis
import json
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class RedisInitializer:
    def __init__(self, host='localhost', port=6379, db=0):
        self.redis_client = redis.Redis(
            host=host,
            port=port,
            db=db,
            decode_responses=True,
            socket_connect_timeout=10,
            socket_timeout=10
        )
        
    def create_sample_users(self):
        """Create sample user data for enrichment"""
        sample_users = {
            1: {"name": "John Smith", "location": "New York", "premium": "true", "join_date": "2023-01-15"},
            2: {"name": "Sarah Johnson", "location": "Los Angeles", "premium": "false", "join_date": "2023-02-20"},
            3: {"name": "Michael Brown", "location": "Chicago", "premium": "true", "join_date": "2023-03-10"},
            4: {"name": "Emily Davis", "location": "Houston", "premium": "false", "join_date": "2023-04-05"},
            5: {"name": "David Wilson", "location": "Phoenix", "premium": "true", "join_date": "2023-05-12"},
            6: {"name": "Lisa Anderson", "location": "Philadelphia", "premium": "false", "join_date": "2023-06-18"},
            7: {"name": "Robert Taylor", "location": "San Antonio", "premium": "true", "join_date": "2023-07-22"},
            8: {"name": "Jennifer Martinez", "location": "San Diego", "premium": "false", "join_date": "2023-08-30"},
            9: {"name": "Christopher Garcia", "location": "Dallas", "premium": "true", "join_date": "2023-09-14"},
            10: {"name": "Amanda Rodriguez", "location": "San Jose", "premium": "false", "join_date": "2023-10-25"},
            11: {"name": "James Lopez", "location": "Austin", "premium": "true", "join_date": "2023-11-08"},
            12: {"name": "Michelle Gonzalez", "location": "Jacksonville", "premium": "false", "join_date": "2023-12-03"},
            13: {"name": "Daniel Perez", "location": "Fort Worth", "premium": "true", "join_date": "2024-01-17"},
            14: {"name": "Nicole Torres", "location": "Columbus", "premium": "false", "join_date": "2024-02-28"},
            15: {"name": "Kevin Ramirez", "location": "Charlotte", "premium": "true", "join_date": "2024-03-11"},
            16: {"name": "Stephanie Reed", "location": "San Francisco", "premium": "false", "join_date": "2024-04-09"},
            17: {"name": "Brian Coleman", "location": "Indianapolis", "premium": "true", "join_date": "2024-05-23"},
            18: {"name": "Rachel Murphy", "location": "Seattle", "premium": "false", "join_date": "2024-06-07"},
            19: {"name": "Steven Bailey", "location": "Denver", "premium": "true", "join_date": "2024-07-19"},
            20: {"name": "Jessica Rivera", "location": "Washington", "premium": "false", "join_date": "2024-08-31"},
            21: {"name": "Thomas Cooper", "location": "Boston", "premium": "true", "join_date": "2024-09-12"},
            22: {"name": "Melissa Richardson", "location": "El Paso", "premium": "false", "join_date": "2024-10-05"},
            23: {"name": "Andrew Cox", "location": "Nashville", "premium": "true", "join_date": "2024-11-18"},
            24: {"name": "Heather Ward", "location": "Detroit", "premium": "false", "join_date": "2024-12-22"},
            25: {"name": "Ryan Torres", "location": "Oklahoma City", "premium": "true", "join_date": "2025-01-14"},
            26: {"name": "Amber Peterson", "location": "Portland", "premium": "false", "join_date": "2025-02-27"},
            27: {"name": "Jason Gray", "location": "Las Vegas", "premium": "true", "join_date": "2025-03-08"},
            28: {"name": "Christina James", "location": "Memphis", "premium": "false", "join_date": "2025-04-16"},
            29: {"name": "Mark Watson", "location": "Louisville", "premium": "true", "join_date": "2025-05-29"},
            30: {"name": "Tiffany Brooks", "location": "Baltimore", "premium": "false", "join_date": "2025-06-03"},
            31: {"name": "Scott Kelly", "location": "Milwaukee", "premium": "true", "join_date": "2025-07-11"},
            32: {"name": "Lauren Sanders", "location": "Albuquerque", "premium": "false", "join_date": "2025-08-25"},
            33: {"name": "Jeffrey Price", "location": "Tucson", "premium": "true", "join_date": "2025-09-07"},
            34: {"name": "Megan Bennett", "location": "Fresno", "premium": "false", "join_date": "2025-10-13"},
            35: {"name": "Timothy Wood", "location": "Sacramento", "premium": "true", "join_date": "2025-11-26"},
            36: {"name": "Kimberly Barnes", "location": "Atlanta", "premium": "false", "join_date": "2025-12-01"},
            37: {"name": "Ronald Ross", "location": "Kansas City", "premium": "true", "join_date": "2026-01-09"},
            38: {"name": "Angela Henderson", "location": "Long Beach", "premium": "false", "join_date": "2026-02-15"},
            39: {"name": "Edward Coleman", "location": "Colorado Springs", "premium": "true", "join_date": "2026-03-28"},
            40: {"name": "Brittany Jenkins", "location": "Raleigh", "premium": "false", "join_date": "2026-04-04"},
            41: {"name": "William Perry", "location": "Miami", "premium": "true", "join_date": "2026-05-17"},
            42: {"name": "Danielle Russell", "location": "Virginia Beach", "premium": "false", "join_date": "2026-06-21"},
            43: {"name": "Richard Diaz", "location": "Oakland", "premium": "true", "join_date": "2026-07-30"},
            44: {"name": "Stephanie Sullivan", "location": "Minneapolis", "premium": "false", "join_date": "2026-08-12"},
            45: {"name": "Joseph Butler", "location": "Tulsa", "premium": "true", "join_date": "2026-09-25"},
            46: {"name": "Crystal Foster", "location": "Arlington", "premium": "false", "join_date": "2026-10-08"},
            47: {"name": "Christopher Gonzales", "location": "Tampa", "premium": "true", "join_date": "2026-11-19"},
            48: {"name": "Erica Bryant", "location": "New Orleans", "premium": "false", "join_date": "2026-12-02"},
            49: {"name": "Matthew Alexander", "location": "Wichita", "premium": "true", "join_date": "2027-01-14"},
            50: {"name": "Monica Griffin", "location": "Cleveland", "premium": "false", "join_date": "2027-02-27"}
        }
        
        return sample_users
    
    def load_users_to_redis(self):
        """Load sample users into Redis"""
        try:
            # Test connection
            self.redis_client.ping()
            logger.info("Connected to Redis successfully")
            
            # Get sample users
            users = self.create_sample_users()
            
            # Load users into Redis using hash sets
            for user_id, user_data in users.items():
                key = f"user:{user_id}"
                self.redis_client.hset(key, mapping=user_data)
                logger.debug(f"Loaded user {user_id}: {user_data['name']}")
            
            # Set expiration for cache management (24 hours)
            for user_id in users.keys():
                key = f"user:{user_id}"
                self.redis_client.expire(key, 86400)  # 24 hours
            
            logger.info(f"Successfully loaded {len(users)} users into Redis")
            
            # Verify data was loaded
            sample_key = "user:1"
            sample_data = self.redis_client.hgetall(sample_key)
            if sample_data:
                logger.info(f"Verification: User 1 data - {sample_data}")
            else:
                logger.warning("Verification failed: No data found for user:1")
                
        except redis.ConnectionError as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
        except Exception as e:
            logger.error(f"Error loading users to Redis: {e}")
            raise
    
    def create_aggregation_keys(self):
        """Create keys for aggregation data"""
        try:
            # Create keys for storing aggregated metrics
            aggregation_keys = {
                "total_events": 0,
                "total_value": 0.0,
                "anomaly_count": 0,
                "last_updated": datetime.now().isoformat()
            }
            
            # Store aggregation metadata
            self.redis_client.hset("pipeline:metrics", mapping=aggregation_keys)
            logger.info("Created aggregation keys in Redis")
            
        except Exception as e:
            logger.error(f"Error creating aggregation keys: {e}")
    
    def run(self):
        """Run the Redis initialization"""
        logger.info("Starting Redis initialization...")
        
        try:
            self.load_users_to_redis()
            self.create_aggregation_keys()
            logger.info("Redis initialization completed successfully")
            
        except Exception as e:
            logger.error(f"Redis initialization failed: {e}")
            raise

def main():
    """Main function to run Redis initialization"""
    initializer = RedisInitializer()
    initializer.run()

if __name__ == "__main__":
    main() 