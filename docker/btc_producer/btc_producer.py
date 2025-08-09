import os
import time
import json
import requests
from kafka import KafkaProducer
from datetime import datetime
import logging
from database import DatabaseManager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BTCProducer:
    def __init__(self):
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.producer = None
        self.db_manager = DatabaseManager()
        self.last_cached_date = None
        self.init_kafka_producer()
    
    def init_kafka_producer(self):
        """Initialize Kafka producer with retry logic"""
        max_retries = 15
        retry_delay = 3
        
        for attempt in range(max_retries):
            try:
                logger.info(f"Attempting to connect to Kafka (attempt {attempt + 1}/{max_retries})")
                self.producer = KafkaProducer(
                    bootstrap_servers=[self.kafka_servers],
                    value_serializer=lambda x: json.dumps(x).encode('utf-8')
                )
                logger.info("Successfully connected to Kafka")
                break
            except Exception as e:
                logger.warning(f"Failed to connect to Kafka (attempt {attempt + 1}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    logger.error("Failed to connect to Kafka after all retries")
                    raise
        
    def get_cached_btc_data(self):
        """Get BTC data from database cache instead of API"""
        session = self.db_manager.get_session()
        try:
            btc_data = self.db_manager.get_latest_btc_price(session)
            if btc_data:
                # Check if we have new data
                current_date = btc_data['date']
                if current_date != self.last_cached_date:
                    self.last_cached_date = current_date
                    logger.info(f"Retrieved cached BTC data: {current_date} - ${btc_data['close']:.2f}")
                    return btc_data
                else:
                    # Same data as before, return None to avoid duplicate sends
                    return None
            else:
                logger.warning("No cached BTC data found, using mock data")
                return self.generate_mock_data()
        except Exception as e:
            logger.error(f"Error getting cached BTC data: {e}")
            return self.generate_mock_data()
        finally:
            session.close()
    
    def fetch_btc_data(self):
        """Legacy method - now redirects to cached data"""
        return self.get_cached_btc_data()
    
    def generate_mock_data(self):
        """Generate mock BTC daily data for demo purposes when API fails"""
        import random
        
        # Base price around current BTC levels with daily volatility
        base_price = 43000 + random.uniform(-5000, 5000)  # Higher daily volatility
        daily_change = random.uniform(-0.05, 0.05)  # +/- 5% daily range
        
        open_price = base_price
        close_price = open_price * (1 + daily_change)
        high_price = max(open_price, close_price) * random.uniform(1.01, 1.05)
        low_price = min(open_price, close_price) * random.uniform(0.95, 0.99)
        
        mock_record = {
            'date': datetime.utcnow().strftime('%Y-%m-%d'),  # Daily format
            'open': open_price,
            'high': high_price,
            'low': low_price,
            'close': close_price,
            'volume': random.uniform(10000, 50000),  # Higher volume for daily
            'market_cap': close_price * 19000000,  # Approximate BTC supply
            'produced_at': datetime.utcnow().isoformat()
        }
        
        logger.info(f"Using mock daily data: {mock_record['date']} - ${mock_record['close']:.2f}")
        return mock_record
    
    def run(self):
        logger.info("Starting BTC Producer...")
        
        while True:
            try:
                btc_data = self.fetch_btc_data()
                if btc_data:
                    # Send to btc_price topic
                    result1 = self.producer.send('btc_price', btc_data)
                    
                    # Also send enriched data directly to btc_features for immediate processing
                    enriched_data = {
                        **btc_data,
                        'sentiment_score': 0.0,
                        'btc_sentiment_score': 0.0, 
                        'sma_20': btc_data['close'],  # Use current price as placeholder
                        'sma_50': btc_data['close'],  # Use current price as placeholder
                        'daily_volatility': (btc_data['high'] - btc_data['low']) / btc_data['open'],
                        'daily_change': btc_data['close'] - btc_data['open'],
                        'price_change': 0.0,
                        'news_count': 0
                    }
                    result2 = self.producer.send('btc_features', enriched_data)
                    
                    # Flush to ensure messages are sent immediately
                    self.producer.flush()
                    
                    logger.info(f"Sent BTC price data: {btc_data['date']} - ${btc_data['close']:.2f}")
                    logger.info(f"Sent BTC features data with volatility: {enriched_data['daily_volatility']:.4f}")
                    
                    # Wait for confirmation
                    try:
                        result1.get(timeout=10)
                        result2.get(timeout=10)
                        logger.info("Both messages confirmed sent successfully")
                    except Exception as e:
                        logger.error(f"Failed to send messages: {e}")
                    
                time.sleep(300)  # Poll every 5 minutes (reduced frequency since using cache)
                
            except KeyboardInterrupt:
                logger.info("Shutting down BTC Producer...")
                break
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
                time.sleep(30)
        
        self.producer.close()

if __name__ == "__main__":
    producer = BTCProducer()
    producer.run()