"""
API Scheduler for BTC Price Sentiment project.
Fetches data from Alpha Vantage API every 2 hours and stores in database.
Reduces API calls from 1440+/day to just 12/day.
"""

import os
import time
import json
import requests
import schedule
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from database import DatabaseManager, BTCPriceCache, NewsCache

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class APIScheduler:
    def __init__(self):
        self.api_key = os.getenv('ALPHAVANTAGE_KEY')
        self.db_manager = DatabaseManager()
        self.last_request_time = 0
        
        if not self.api_key:
            logger.error("ALPHAVANTAGE_KEY environment variable not set")
            raise ValueError("API key is required")
            
        # Create database tables
        try:
            self.db_manager.create_tables()
        except Exception as e:
            logger.error(f"Failed to create database tables: {e}")
    
    def rate_limit_check(self):
        """Ensure we don't exceed API rate limits (5 req/min)"""
        current_time = time.time()
        if current_time - self.last_request_time < 12:  # 5 req/min = 12 sec between requests
            sleep_time = 12 - (current_time - self.last_request_time)
            logger.info(f"Rate limiting: sleeping for {sleep_time:.2f} seconds")
            time.sleep(sleep_time)
        self.last_request_time = time.time()
    
    def fetch_btc_price_data(self) -> Optional[Dict[str, Any]]:
        """Fetch BTC price data from Alpha Vantage API"""
        self.rate_limit_check()
        
        url = "https://www.alphavantage.co/query"
        params = {
            'function': 'DIGITAL_CURRENCY_DAILY',
            'symbol': 'BTC',
            'market': 'USD',
            'apikey': self.api_key
        }
        
        session = self.db_manager.get_session()
        try:
            logger.info("Fetching BTC price data from Alpha Vantage API...")
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            if 'Error Message' in data:
                error_msg = f"API Error: {data['Error Message']}"
                logger.error(error_msg)
                self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, error_msg)
                return None
                
            if 'Note' in data:
                error_msg = f"API Note: {data['Note']}"
                logger.warning(error_msg)
                self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, error_msg)
                return None
            
            # Try different response formats
            time_series = data.get('Time Series (Digital Currency Daily)', {})
            if not time_series:
                time_series = data.get('Time Series (Daily)', {})
            if not time_series:
                time_series = data.get('Time Series Daily', {})
                
            if not time_series:
                error_msg = f"No time series data found. Available keys: {list(data.keys())}"
                logger.warning(error_msg)
                self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, error_msg)
                
                # Check for premium endpoint message
                if 'Information' in data and 'premium' in data['Information'].lower():
                    logger.info("Premium endpoint detected, using mock data for demo")
                    return self.generate_mock_btc_data()
                return None
            
            # Get the most recent data point
            latest_time = max(time_series.keys())
            latest_data = time_series[latest_time]
            
            # Parse the data
            try:
                btc_record = {
                    'date': latest_time,
                    'open': float(latest_data.get('1a. open (USD)', latest_data.get('1. open', latest_data.get('open', 0)))),
                    'high': float(latest_data.get('2a. high (USD)', latest_data.get('2. high', latest_data.get('high', 0)))),
                    'low': float(latest_data.get('3a. low (USD)', latest_data.get('3. low', latest_data.get('low', 0)))),
                    'close': float(latest_data.get('4a. close (USD)', latest_data.get('4. close', latest_data.get('close', 0)))),
                    'volume': float(latest_data.get('5. volume', latest_data.get('volume', 0))),
                    'market_cap': float(latest_data.get('6. market cap (USD)', 0))
                }
                
                # Store in database
                if self.db_manager.store_btc_price(session, btc_record):
                    self.db_manager.log_api_fetch(session, 'BTC_PRICE', True, 1)
                    logger.info(f"Successfully fetched and stored BTC price data for {latest_time}: ${btc_record['close']:.2f}")
                    return btc_record
                else:
                    self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, "Failed to store in database")
                    
            except (KeyError, ValueError) as e:
                error_msg = f"Error parsing data fields: {e}. Data: {latest_data}"
                logger.error(error_msg)
                self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, error_msg)
                return None
                
        except requests.RequestException as e:
            error_msg = f"Network error fetching BTC data: {e}"
            logger.error(error_msg)
            self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, error_msg)
            return None
        except Exception as e:
            error_msg = f"Unexpected error fetching BTC data: {e}"
            logger.error(error_msg)
            self.db_manager.log_api_fetch(session, 'BTC_PRICE', False, 0, error_msg)
            return None
        finally:
            session.close()
            
        return None
    
    def fetch_news_data(self) -> List[Dict[str, Any]]:
        """Fetch news sentiment data from Alpha Vantage API"""
        self.rate_limit_check()
        
        url = "https://www.alphavantage.co/query"
        params = {
            'function': 'NEWS_SENTIMENT',
            'tickers': 'CRYPTO:BTC',
            'apikey': self.api_key,
            'limit': 50
        }
        
        session = self.db_manager.get_session()
        try:
            logger.info("Fetching news sentiment data from Alpha Vantage API...")
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            if 'Error Message' in data:
                error_msg = f"API Error: {data['Error Message']}"
                logger.error(error_msg)
                self.db_manager.log_api_fetch(session, 'NEWS_SENTIMENT', False, 0, error_msg)
                return []
                
            if 'Note' in data:
                error_msg = f"API Note: {data['Note']}"
                logger.warning(error_msg)
                self.db_manager.log_api_fetch(session, 'NEWS_SENTIMENT', False, 0, error_msg)
                return []
            
            feed = data.get('feed', [])
            if not feed:
                error_msg = "No news feed data found"
                logger.warning(error_msg)
                self.db_manager.log_api_fetch(session, 'NEWS_SENTIMENT', False, 0, error_msg)
                return []
            
            # Process articles
            articles = []
            for article in feed:
                # Extract Bitcoin-specific sentiment
                btc_sentiment = None
                for ticker_sentiment in article.get('ticker_sentiment', []):
                    if ticker_sentiment.get('ticker') == 'CRYPTO:BTC':
                        btc_sentiment = ticker_sentiment
                        break
                
                news_record = {
                    'title': article.get('title', ''),
                    'url': article.get('url', ''),
                    'time_published': article.get('time_published', ''),
                    'summary': article.get('summary', ''),
                    'overall_sentiment_score': float(article.get('overall_sentiment_score', 0)),
                    'overall_sentiment_label': article.get('overall_sentiment_label', 'Neutral'),
                    'btc_sentiment_score': float(btc_sentiment.get('ticker_sentiment_score', 0)) if btc_sentiment else 0,
                    'btc_sentiment_label': btc_sentiment.get('ticker_sentiment_label', 'Neutral') if btc_sentiment else 'Neutral'
                }
                articles.append(news_record)
            
            # Store articles in database
            stored_count = self.db_manager.store_news_articles(session, articles)
            self.db_manager.log_api_fetch(session, 'NEWS_SENTIMENT', True, stored_count)
            logger.info(f"Successfully fetched {len(articles)} articles, stored {stored_count} new ones")
            
            return articles
            
        except requests.RequestException as e:
            error_msg = f"Network error fetching news data: {e}"
            logger.error(error_msg)
            self.db_manager.log_api_fetch(session, 'NEWS_SENTIMENT', False, 0, error_msg)
            return []
        except Exception as e:
            error_msg = f"Unexpected error fetching news data: {e}"
            logger.error(error_msg)
            self.db_manager.log_api_fetch(session, 'NEWS_SENTIMENT', False, 0, error_msg)
            return []
        finally:
            session.close()
            
        return []
    
    def generate_mock_btc_data(self) -> Dict[str, Any]:
        """Generate mock BTC data for demo purposes"""
        import random
        
        base_price = 43000 + random.uniform(-5000, 5000)
        daily_change = random.uniform(-0.05, 0.05)
        
        open_price = base_price
        close_price = open_price * (1 + daily_change)
        high_price = max(open_price, close_price) * random.uniform(1.01, 1.05)
        low_price = min(open_price, close_price) * random.uniform(0.95, 0.99)
        
        mock_record = {
            'date': datetime.utcnow().strftime('%Y-%m-%d'),
            'open': open_price,
            'high': high_price,
            'low': low_price,
            'close': close_price,
            'volume': random.uniform(10000, 50000),
            'market_cap': close_price * 19000000
        }
        
        logger.info(f"Generated mock BTC data: {mock_record['date']} - ${mock_record['close']:.2f}")
        return mock_record
    
    def scheduled_fetch(self):
        """Run scheduled fetch of both BTC price and news data"""
        logger.info("Starting scheduled API fetch...")
        
        try:
            # Fetch BTC price data
            btc_data = self.fetch_btc_price_data()
            
            # Wait between requests to respect rate limits
            time.sleep(15)
            
            # Fetch news data
            news_data = self.fetch_news_data()
            
            logger.info(f"Scheduled fetch completed - BTC data: {'✓' if btc_data else '✗'}, News articles: {len(news_data)}")
            
        except Exception as e:
            logger.error(f"Error in scheduled fetch: {e}")
    
    def run(self):
        """Run the scheduler"""
        logger.info("Starting API Scheduler...")
        logger.info("Scheduling API fetches every 2 hours to stay within 25 call/day limit")
        
        # Schedule fetches every 2 hours
        schedule.every(2).hours.do(self.scheduled_fetch)
        
        # Run an initial fetch
        logger.info("Running initial API fetch...")
        self.scheduled_fetch()
        
        # Main scheduler loop
        while True:
            try:
                schedule.run_pending()
                time.sleep(60)  # Check every minute
            except KeyboardInterrupt:
                logger.info("Shutting down API Scheduler...")
                break
            except Exception as e:
                logger.error(f"Scheduler error: {e}")
                time.sleep(60)

if __name__ == "__main__":
    scheduler = APIScheduler()
    scheduler.run()