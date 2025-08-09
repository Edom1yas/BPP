"""
Test configuration and fixtures for BTC Price Sentiment System
"""

import pytest
import os
import json
import psycopg2
from datetime import datetime, date
from unittest.mock import Mock, patch
import pandas as pd

# Test environment variables
@pytest.fixture(scope="session", autouse=True)
def setup_test_env():
    """Set up test environment variables"""
    os.environ['POSTGRES_HOST'] = 'localhost'
    os.environ['POSTGRES_PORT'] = '5432'
    os.environ['POSTGRES_DB'] = 'postgres'
    os.environ['POSTGRES_USER'] = 'btc_app'
    os.environ['POSTGRES_PASSWORD'] = 'btc_secure_password_2024'
    os.environ['KAFKA_BOOTSTRAP_SERVERS'] = 'localhost:9092'
    os.environ['ALPHAVANTAGE_KEY'] = 'test_api_key'

@pytest.fixture
def sample_btc_data():
    """Sample BTC price data for testing"""
    return {
        'date': '2025-08-05',
        'open': 115056.14,
        'high': 115106.72,
        'low': 114840.1,
        'close': 114988.65,
        'volume': 72.14,
        'market_cap': 0,
        'produced_at': datetime.now().isoformat()
    }

@pytest.fixture
def sample_news_data():
    """Sample news data for testing"""
    return {
        'title': 'Bitcoin shows strong momentum',
        'url': 'https://example.com/news/1',
        'time_published': '20250805T120000',
        'summary': 'Bitcoin market analysis shows positive trends',
        'overall_sentiment_score': 0.15,
        'overall_sentiment_label': 'Somewhat-Bullish',
        'btc_sentiment_score': 0.18,
        'btc_sentiment_label': 'Bullish',
        'produced_at': datetime.now().isoformat()
    }

@pytest.fixture
def sample_forecast_data():
    """Sample forecast data for testing"""
    return {
        'date': '2025-08-06',
        'current_price': 114988.65,
        'predicted_price': 116500.0,
        'lower_bound': 115000.0,
        'upper_bound': 118000.0,
        'confidence_interval': 3000.0,
        'sentiment_score': 0.15,
        'btc_sentiment_score': 0.18,
        'forecast_horizon': '1_day',
        'generated_at': datetime.now().isoformat()
    }

@pytest.fixture
def mock_database_connection():
    """Mock database connection for testing"""
    mock_conn = Mock()
    mock_cursor = Mock()
    mock_conn.cursor.return_value = mock_cursor
    
    with patch('psycopg2.connect', return_value=mock_conn):
        yield mock_conn, mock_cursor

@pytest.fixture
def mock_kafka_producer():
    """Mock Kafka producer for testing"""
    with patch('kafka.KafkaProducer') as mock_producer:
        yield mock_producer

@pytest.fixture
def mock_kafka_consumer():
    """Mock Kafka consumer for testing"""
    with patch('kafka.KafkaConsumer') as mock_consumer:
        yield mock_consumer

@pytest.fixture
def historical_price_data():
    """Sample historical price data for Prophet model testing"""
    dates = pd.date_range(start='2024-01-01', end='2025-08-05', freq='D')
    data = []
    base_price = 40000
    
    for i, date in enumerate(dates):
        # Simulate realistic price movement
        price_change = (i * 0.1) + (i % 30 - 15) * 100  # Trend + volatility
        close_price = base_price + price_change
        
        data.append({
            'date': date.strftime('%Y-%m-%d'),
            'open': close_price - 100,
            'high': close_price + 200,
            'low': close_price - 150,
            'close': close_price,
            'volume': 1000 + (i % 100),
            'market_cap': 0,
            'sentiment_score': 0.0,
            'btc_sentiment_score': 0.0,
            'sma_20': close_price,
            'sma_50': close_price,
            'daily_volatility': 0.02,
            'daily_change': 100,
            'price_change': 0.0,
            'news_count': 0
        })
    
    return data[-100:]  # Return last 100 days