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

class NewsProducer:
    def __init__(self):
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.producer = None
        self.db_manager = DatabaseManager()
        self.sent_articles = set()  # Track articles we've already sent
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
        
    def get_cached_news_data(self):
        """Get news data from database cache instead of API"""
        session = self.db_manager.get_session()
        try:
            news_articles = self.db_manager.get_recent_news(session, limit=50)
            
            # Filter out articles we've already sent
            new_articles = []
            for article in news_articles:
                if article['url'] not in self.sent_articles:
                    self.sent_articles.add(article['url'])
                    new_articles.append(article)
            
            if new_articles:
                logger.info(f"Retrieved {len(new_articles)} new cached news articles")
            
            return new_articles
            
        except Exception as e:
            logger.error(f"Error getting cached news data: {e}")
            return self.generate_mock_news()  # Fallback to mock data
        finally:
            session.close()
    
    def fetch_news_data(self):
        """Legacy method - now redirects to cached data"""
        return self.get_cached_news_data()
    
    def generate_mock_news(self):
        """Generate mock news data for demo purposes when API fails"""
        import random
        
        mock_headlines = [
            "Bitcoin shows strong momentum as institutional adoption grows",
            "Crypto market volatility continues amid regulatory developments", 
            "Major exchange announces new Bitcoin trading features",
            "Blockchain technology adoption accelerates in financial sector",
            "Bitcoin price analysis: Technical indicators suggest bullish trend"
        ]
        
        sentiment_scores = [-0.2, -0.1, 0.0, 0.1, 0.2, 0.3]
        sentiment_labels = ['Bearish', 'Somewhat-Bearish', 'Neutral', 'Somewhat-Bullish', 'Bullish']
        
        mock_articles = []
        for i in range(random.randint(1, 3)):
            sentiment_score = random.choice(sentiment_scores)
            sentiment_label = random.choice(sentiment_labels)
            
            article = {
                'title': random.choice(mock_headlines),
                'url': f'https://example.com/news/{i}',
                'time_published': datetime.utcnow().strftime('%Y%m%dT%H%M%S'),
                'summary': f'Mock news article about Bitcoin and cryptocurrency markets. Sentiment: {sentiment_label}',
                'overall_sentiment_score': sentiment_score,
                'overall_sentiment_label': sentiment_label,
                'btc_sentiment_score': sentiment_score * random.uniform(0.8, 1.2),
                'btc_sentiment_label': sentiment_label,
                'produced_at': datetime.utcnow().isoformat()
            }
            mock_articles.append(article)
        
        logger.info(f"Using mock news data: {len(mock_articles)} articles")
        return mock_articles
    
    def run(self):
        logger.info("Starting News Producer...")
        
        while True:
            try:
                news_articles = self.fetch_news_data()
                for article in news_articles:
                    self.producer.send('btc_news', article)
                    logger.info(f"Sent news: {article['title'][:50]}... (sentiment: {article['overall_sentiment_score']:.2f})")
                
                if news_articles:
                    logger.info(f"Sent {len(news_articles)} new articles")
                    
                time.sleep(600)  # Poll every 10 minutes (reduced frequency since using cache)
                
            except KeyboardInterrupt:
                logger.info("Shutting down News Producer...")
                break
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
                time.sleep(60)
        
        self.producer.close()

if __name__ == "__main__":
    producer = NewsProducer()
    producer.run()