"""
Test database operations and caching functionality
"""

import pytest
import psycopg2
from datetime import datetime, date
from unittest.mock import Mock, patch, MagicMock
import sys
import os

# Add the docker directories to path for imports
sys.path.append('/home/edom/repos/BtcPriceSentiment/docker/scheduler')
sys.path.append('/home/edom/repos/BtcPriceSentiment/docker/btc_producer')

from database import DatabaseManager


class TestDatabaseManager:
    """Test the DatabaseManager class functionality"""
    
    def test_connection_success(self, mock_database_connection):
        """Test successful database connection"""
        mock_conn, mock_cursor = mock_database_connection
        
        db_manager = DatabaseManager()
        connection = db_manager.get_connection()
        
        assert connection is not None
        
    def test_connection_failure(self):
        """Test database connection failure handling"""
        with patch('psycopg2.connect', side_effect=psycopg2.OperationalError("Connection failed")):
            db_manager = DatabaseManager()
            connection = db_manager.get_connection()
            assert connection is None
    
    def test_store_btc_price_data(self, mock_database_connection, sample_btc_data):
        """Test storing BTC price data"""
        mock_conn, mock_cursor = mock_database_connection
        
        db_manager = DatabaseManager()
        result = db_manager.store_btc_price_data(sample_btc_data)
        
        # Verify the INSERT query was executed
        mock_cursor.execute.assert_called()
        mock_conn.commit.assert_called()
        assert result is True
    
    def test_store_btc_price_data_duplicate(self, mock_database_connection, sample_btc_data):
        """Test handling duplicate BTC price data"""
        mock_conn, mock_cursor = mock_database_connection
        mock_cursor.execute.side_effect = psycopg2.IntegrityError("Duplicate key value")
        
        db_manager = DatabaseManager()
        result = db_manager.store_btc_price_data(sample_btc_data)
        
        # Should handle the duplicate gracefully
        assert result is False
    
    def test_get_cached_btc_data(self, mock_database_connection):
        """Test retrieving cached BTC data"""
        mock_conn, mock_cursor = mock_database_connection
        
        # Mock database return data
        mock_cursor.fetchall.return_value = [
            (date(2025, 8, 5), 115056.14, 115106.72, 114840.1, 114988.65, 72.14, 0, 0.0, 0.0)
        ]
        mock_cursor.description = [
            ('date',), ('open_price',), ('high_price',), ('low_price',), 
            ('close_price',), ('volume',), ('market_cap',), ('sentiment_score',), ('btc_sentiment_score',)
        ]
        
        db_manager = DatabaseManager()
        result = db_manager.get_cached_btc_data()
        
        assert len(result) == 1
        assert result[0]['close_price'] == 114988.65
        mock_cursor.execute.assert_called()
    
    def test_get_cached_btc_data_empty(self, mock_database_connection):
        """Test retrieving cached BTC data when empty"""
        mock_conn, mock_cursor = mock_database_connection
        mock_cursor.fetchall.return_value = []
        
        db_manager = DatabaseManager()
        result = db_manager.get_cached_btc_data()
        
        assert result == []
    
    def test_store_news_data(self, mock_database_connection, sample_news_data):
        """Test storing news sentiment data"""
        mock_conn, mock_cursor = mock_database_connection
        
        db_manager = DatabaseManager()
        result = db_manager.store_news_data(sample_news_data)
        
        mock_cursor.execute.assert_called()
        mock_conn.commit.assert_called()
        assert result is True
    
    def test_log_api_fetch(self, mock_database_connection):
        """Test logging API fetch attempts"""
        mock_conn, mock_cursor = mock_database_connection
        
        db_manager = DatabaseManager()
        result = db_manager.log_api_fetch('btc_price', True, None)
        
        mock_cursor.execute.assert_called()
        mock_conn.commit.assert_called()
        assert result is True
    
    def test_log_api_fetch_failure(self, mock_database_connection):
        """Test logging failed API fetch"""
        mock_conn, mock_cursor = mock_database_connection
        
        db_manager = DatabaseManager()
        result = db_manager.log_api_fetch('btc_price', False, 'Rate limit exceeded')
        
        mock_cursor.execute.assert_called()
        mock_conn.commit.assert_called()
        assert result is True
    
    def test_get_last_fetch_time(self, mock_database_connection):
        """Test getting last successful fetch time"""
        mock_conn, mock_cursor = mock_database_connection
        test_time = datetime(2025, 8, 5, 12, 0, 0)
        mock_cursor.fetchone.return_value = (test_time,)
        
        db_manager = DatabaseManager()
        result = db_manager.get_last_fetch_time('btc_price')
        
        assert result == test_time
        mock_cursor.execute.assert_called()
    
    def test_get_last_fetch_time_none(self, mock_database_connection):
        """Test getting last fetch time when no records exist"""
        mock_conn, mock_cursor = mock_database_connection
        mock_cursor.fetchone.return_value = None
        
        db_manager = DatabaseManager()
        result = db_manager.get_last_fetch_time('btc_price')
        
        assert result is None
    
    def test_close_connection(self, mock_database_connection):
        """Test closing database connection"""
        mock_conn, mock_cursor = mock_database_connection
        
        db_manager = DatabaseManager()
        db_manager.connection = mock_conn
        db_manager.close()
        
        mock_conn.close.assert_called()


class TestDatabaseIntegration:
    """Integration tests for database operations"""
    
    @pytest.mark.integration
    def test_full_data_flow(self, sample_btc_data, sample_news_data):
        """Test complete data storage and retrieval flow"""
        # This would be an actual database test
        # Skip if no test database available
        pytest.skip("Requires test database setup")
    
    @pytest.mark.integration
    def test_concurrent_access(self):
        """Test concurrent database access"""
        pytest.skip("Requires test database setup")
    
    @pytest.mark.integration
    def test_database_constraints(self):
        """Test database constraints and foreign keys"""
        pytest.skip("Requires test database setup")