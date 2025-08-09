"""
Test API scheduler service functionality
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timedelta
import requests
import sys
import os

# Add the scheduler directory to path for imports
sys.path.append('/home/edom/repos/BtcPriceSentiment/docker/scheduler')

from api_scheduler import APIScheduler


class TestAPIScheduler:
    """Test the APIScheduler class functionality"""
    
    @pytest.fixture
    def scheduler(self):
        """Create APIScheduler instance for testing"""
        with patch.dict(os.environ, {
            'ALPHAVANTAGE_KEY': 'test_api_key',
            'POSTGRES_HOST': 'localhost',
            'POSTGRES_USER': 'test_user',
            'POSTGRES_PASSWORD': 'test_pass',
            'POSTGRES_DB': 'test_db'
        }):
            return APIScheduler()
    
    def test_init(self, scheduler):
        """Test APIScheduler initialization"""
        assert scheduler.api_key == 'test_api_key'
        assert scheduler.base_url == 'https://www.alphavantage.co/query'
    
    @patch('requests.get')
    def test_fetch_btc_price_data_success(self, mock_get, scheduler):
        """Test successful BTC price data fetch"""
        # Mock successful API response
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "Time Series (Digital Currency Daily)": {
                "2025-08-05": {
                    "1a. open (USD)": "115056.14",
                    "2a. high (USD)": "115106.72",
                    "3a. low (USD)": "114840.10",
                    "4a. close (USD)": "114988.65",
                    "5. volume": "72.14",
                    "6. market cap (USD)": "2273058432.96"
                }
            }
        }
        mock_get.return_value = mock_response
        
        result = scheduler.fetch_btc_price_data()
        
        assert result is not None
        assert result['close'] == 114988.65
        assert result['volume'] == 72.14
        assert result['date'] == '2025-08-05'
    
    @patch('requests.get')
    def test_fetch_btc_price_data_api_error(self, mock_get, scheduler):
        """Test BTC price data fetch with API error"""
        mock_response = Mock()
        mock_response.status_code = 500
        mock_get.return_value = mock_response
        
        result = scheduler.fetch_btc_price_data()
        
        assert result is None
    
    @patch('requests.get')
    def test_fetch_btc_price_data_rate_limit(self, mock_get, scheduler):
        """Test BTC price data fetch with rate limiting"""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "Information": "Thank you for using Alpha Vantage! Our standard API call frequency is 5 calls per minute"
        }
        mock_get.return_value = mock_response
        
        result = scheduler.fetch_btc_price_data()
        
        assert result is None
    
    @patch('requests.get')
    def test_fetch_btc_price_data_connection_error(self, mock_get, scheduler):
        """Test BTC price data fetch with connection error"""
        mock_get.side_effect = requests.ConnectionError("Connection failed")
        
        result = scheduler.fetch_btc_price_data()
        
        assert result is None
    
    @patch('requests.get')
    def test_fetch_news_data_success(self, mock_get, scheduler):
        """Test successful news data fetch"""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "feed": [
                {
                    "title": "Bitcoin shows strong momentum",
                    "url": "https://example.com/news/1",
                    "time_published": "20250805T120000",
                    "summary": "Bitcoin market analysis shows positive trends",
                    "overall_sentiment_score": 0.15,
                    "overall_sentiment_label": "Somewhat-Bullish",
                    "ticker_sentiment": [
                        {
                            "ticker": "BTC",
                            "relevance_score": "0.9",
                            "ticker_sentiment_score": "0.18",
                            "ticker_sentiment_label": "Bullish"
                        }
                    ]
                }
            ]
        }
        mock_get.return_value = mock_response
        
        result = scheduler.fetch_news_data()
        
        assert len(result) == 1
        assert result[0]['title'] == "Bitcoin shows strong momentum"
        assert result[0]['btc_sentiment_score'] == 0.18
    
    @patch('requests.get')
    def test_fetch_news_data_no_btc_sentiment(self, mock_get, scheduler):
        """Test news data fetch when no BTC sentiment available"""
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "feed": [
                {
                    "title": "General market news",
                    "url": "https://example.com/news/2",
                    "time_published": "20250805T130000",
                    "summary": "General market trends",
                    "overall_sentiment_score": 0.05,
                    "overall_sentiment_label": "Neutral",
                    "ticker_sentiment": []
                }
            ]
        }
        mock_get.return_value = mock_response
        
        result = scheduler.fetch_news_data()
        
        assert len(result) == 1
        assert result[0]['btc_sentiment_score'] == 0.0
        assert result[0]['btc_sentiment_label'] == 'Neutral'
    
    def test_should_fetch_data_first_time(self, scheduler):
        """Test should_fetch_data returns True for first fetch"""
        with patch.object(scheduler.db_manager, 'get_last_fetch_time', return_value=None):
            assert scheduler.should_fetch_data('btc_price') is True
    
    def test_should_fetch_data_recent_fetch(self, scheduler):
        """Test should_fetch_data returns False for recent fetch"""
        recent_time = datetime.now() - timedelta(minutes=30)
        with patch.object(scheduler.db_manager, 'get_last_fetch_time', return_value=recent_time):
            assert scheduler.should_fetch_data('btc_price') is False
    
    def test_should_fetch_data_old_fetch(self, scheduler):
        """Test should_fetch_data returns True for old fetch"""
        old_time = datetime.now() - timedelta(hours=3)
        with patch.object(scheduler.db_manager, 'get_last_fetch_time', return_value=old_time):
            assert scheduler.should_fetch_data('btc_price') is True
    
    @patch.object(APIScheduler, 'fetch_btc_price_data')
    @patch.object(APIScheduler, 'fetch_news_data')
    def test_scheduled_fetch_success(self, mock_fetch_news, mock_fetch_btc, scheduler):
        """Test successful scheduled fetch"""
        # Mock successful data fetches
        mock_fetch_btc.return_value = {
            'date': '2025-08-05',
            'open': 115056.14,
            'close': 114988.65
        }
        mock_fetch_news.return_value = [
            {
                'title': 'Test news',
                'overall_sentiment_score': 0.1
            }
        ]
        
        # Mock database operations
        with patch.object(scheduler.db_manager, 'should_fetch_data', return_value=True), \
             patch.object(scheduler.db_manager, 'store_btc_price_data', return_value=True), \
             patch.object(scheduler.db_manager, 'store_news_data', return_value=True), \
             patch.object(scheduler.db_manager, 'log_api_fetch', return_value=True):
            
            scheduler.scheduled_fetch()
            
            mock_fetch_btc.assert_called_once()
            mock_fetch_news.assert_called_once()
    
    @patch.object(APIScheduler, 'fetch_btc_price_data')
    def test_scheduled_fetch_skip_recent(self, mock_fetch_btc, scheduler):
        """Test scheduled fetch skips when data is recent"""
        with patch.object(scheduler.db_manager, 'should_fetch_data', return_value=False):
            scheduler.scheduled_fetch()
            
            mock_fetch_btc.assert_not_called()
    
    @patch.object(APIScheduler, 'fetch_btc_price_data')
    def test_scheduled_fetch_api_failure(self, mock_fetch_btc, scheduler):
        """Test scheduled fetch handles API failure"""
        mock_fetch_btc.return_value = None
        
        with patch.object(scheduler.db_manager, 'should_fetch_data', return_value=True), \
             patch.object(scheduler.db_manager, 'log_api_fetch', return_value=True) as mock_log:
            
            scheduler.scheduled_fetch()
            
            # Should log the failure
            mock_log.assert_called_with('btc_price', False, 'Failed to fetch BTC price data')
    
    def test_start_scheduler(self, scheduler):
        """Test scheduler start functionality"""
        with patch('time.sleep') as mock_sleep, \
             patch.object(scheduler, 'scheduled_fetch') as mock_fetch:
            
            # Mock to prevent infinite loop
            mock_sleep.side_effect = KeyboardInterrupt()
            
            try:
                scheduler.start()
            except KeyboardInterrupt:
                pass
            
            mock_fetch.assert_called()
    
    def test_parse_time_published(self, scheduler):
        """Test parsing time_published format"""
        time_str = "20250805T120000"
        result = scheduler._parse_time_published(time_str)
        
        expected = datetime(2025, 8, 5, 12, 0, 0)
        assert result == expected
    
    def test_parse_time_published_invalid(self, scheduler):
        """Test parsing invalid time_published format"""
        time_str = "invalid_format"
        result = scheduler._parse_time_published(time_str)
        
        # Should return current time for invalid format
        assert isinstance(result, datetime)
    
    def test_rate_limit_handling(self, scheduler):
        """Test rate limit handling logic"""
        # Test that scheduler respects rate limits
        with patch('time.sleep') as mock_sleep:
            scheduler._handle_rate_limit()
            mock_sleep.assert_called_with(60)  # Should wait 1 minute


class TestSchedulerIntegration:
    """Integration tests for API scheduler"""
    
    @pytest.mark.integration
    def test_real_api_call(self):
        """Test actual API call (requires valid API key)"""
        pytest.skip("Requires valid API key and internet connection")
    
    @pytest.mark.integration
    def test_database_integration(self):
        """Test scheduler with real database"""
        pytest.skip("Requires test database setup")
    
    @pytest.mark.integration
    def test_full_scheduling_cycle(self):
        """Test complete scheduling cycle"""
        pytest.skip("Requires full environment setup")