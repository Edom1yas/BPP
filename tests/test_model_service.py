"""
Test model service and Prophet predictions functionality
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
import pandas as pd
import numpy as np
from datetime import datetime, date, timedelta
import json
import sys
import os

# Add the model service directory to path for imports
sys.path.append('/home/edom/repos/BtcPriceSentiment/docker/model_service')

try:
    from service import PredictionService
    from prophet import Prophet
except ImportError:
    pytest.skip("Prophet not available for testing", allow_module_level=True)


class TestPredictionService:
    """Test the PredictionService class functionality"""
    
    @pytest.fixture
    def prediction_service(self):
        """Create PredictionService instance for testing"""
        with patch.dict(os.environ, {
            'POSTGRES_HOST': 'localhost',
            'POSTGRES_USER': 'test_user',
            'POSTGRES_PASSWORD': 'test_pass',
            'POSTGRES_DB': 'test_db'
        }):
            return PredictionService()
    
    def test_init(self, prediction_service):
        """Test PredictionService initialization"""
        assert prediction_service.model is None
        assert prediction_service.last_prediction is None
        assert hasattr(prediction_service, 'db_params')
    
    def test_prepare_training_data(self, prediction_service, historical_price_data):
        """Test preparing data for Prophet training"""
        # Convert sample data to DataFrame
        df = pd.DataFrame(historical_price_data)
        
        result = prediction_service.prepare_training_data(df)
        
        assert 'ds' in result.columns
        assert 'y' in result.columns
        assert len(result) == len(historical_price_data)
        assert result['y'].dtype in [np.float64, np.float32]
    
    def test_prepare_training_data_with_regressors(self, prediction_service, historical_price_data):
        """Test preparing data with additional regressors"""
        df = pd.DataFrame(historical_price_data)
        
        result = prediction_service.prepare_training_data(df)
        
        # Check for additional regressors
        expected_columns = ['ds', 'y', 'sentiment_score', 'btc_sentiment_score', 'sma_20', 'sma_50', 'daily_volatility']
        for col in expected_columns:
            if col in df.columns:
                assert col in result.columns
    
    def test_prepare_training_data_empty(self, prediction_service):
        """Test preparing empty data"""
        df = pd.DataFrame()
        
        result = prediction_service.prepare_training_data(df)
        
        assert result.empty
    
    @patch('prophet.Prophet')
    def test_train_model_success(self, mock_prophet, prediction_service, historical_price_data):
        """Test successful model training"""
        mock_model = Mock()
        mock_prophet.return_value = mock_model
        mock_model.fit.return_value = mock_model
        
        df = pd.DataFrame(historical_price_data)
        training_data = prediction_service.prepare_training_data(df)
        
        result = prediction_service.train_model(training_data)
        
        assert result is True
        assert prediction_service.model == mock_model
        mock_model.fit.assert_called_once()
    
    @patch('prophet.Prophet')
    def test_train_model_insufficient_data(self, mock_prophet, prediction_service):
        """Test model training with insufficient data"""
        # Create minimal dataset (less than 20 points)
        df = pd.DataFrame({
            'date': pd.date_range('2025-08-01', periods=10),
            'close': np.random.randn(10) + 100000
        })
        training_data = prediction_service.prepare_training_data(df)
        
        result = prediction_service.train_model(training_data)
        
        assert result is False
        mock_prophet.assert_not_called()
    
    @patch('prophet.Prophet')
    def test_train_model_failure(self, mock_prophet, prediction_service, historical_price_data):
        """Test model training failure"""
        mock_model = Mock()
        mock_prophet.return_value = mock_model
        mock_model.fit.side_effect = Exception("Training failed")
        
        df = pd.DataFrame(historical_price_data)
        training_data = prediction_service.prepare_training_data(df)
        
        result = prediction_service.train_model(training_data)
        
        assert result is False
        assert prediction_service.model is None
    
    def test_make_prediction_no_model(self, prediction_service):
        """Test making prediction without trained model"""
        current_data = {
            'close': 100000,
            'sentiment_score': 0.1,
            'btc_sentiment_score': 0.2
        }
        
        result = prediction_service.make_prediction(current_data)
        
        assert result is None
    
    @patch('prophet.Prophet')
    def test_make_prediction_success(self, mock_prophet, prediction_service):
        """Test successful prediction"""
        # Mock trained model
        mock_model = Mock()
        prediction_service.model = mock_model
        
        # Mock prediction output
        future_df = pd.DataFrame({
            'ds': [datetime.now() + timedelta(days=1)],
            'yhat': [105000.0],
            'yhat_lower': [103000.0],
            'yhat_upper': [107000.0]
        })
        mock_model.make_future_dataframe.return_value = future_df
        mock_model.predict.return_value = future_df
        
        current_data = {
            'close': 100000,
            'sentiment_score': 0.1,
            'btc_sentiment_score': 0.2
        }
        
        result = prediction_service.make_prediction(current_data)
        
        assert result is not None
        assert 'predicted_price' in result
        assert 'confidence_interval' in result
        assert result['predicted_price'] == 105000.0
    
    @patch('prophet.Prophet')
    def test_make_prediction_with_regressors(self, mock_prophet, prediction_service):
        """Test prediction with additional regressors"""
        mock_model = Mock()
        prediction_service.model = mock_model
        
        future_df = pd.DataFrame({
            'ds': [datetime.now() + timedelta(days=1)],
            'yhat': [105000.0],
            'yhat_lower': [103000.0],
            'yhat_upper': [107000.0],
            'sentiment_score': [0.1],
            'btc_sentiment_score': [0.2]
        })
        mock_model.make_future_dataframe.return_value = future_df
        mock_model.predict.return_value = future_df
        
        current_data = {
            'close': 100000,
            'sentiment_score': 0.1,
            'btc_sentiment_score': 0.2,
            'sma_20': 99000,
            'sma_50': 98000,
            'daily_volatility': 0.02
        }
        
        result = prediction_service.make_prediction(current_data)
        
        assert result is not None
        assert result['sentiment_score'] == 0.1
        assert result['btc_sentiment_score'] == 0.2
    
    def test_load_historical_data(self, prediction_service):
        """Test loading historical data from database"""
        mock_data = [
            (date(2025, 8, 1), 100000, 101000, 99000, 100500, 1000, 0, 0.1, 0.2),
            (date(2025, 8, 2), 100500, 101500, 100000, 101000, 1100, 0, 0.0, 0.1)
        ]
        
        with patch('psycopg2.connect') as mock_connect:
            mock_conn = Mock()
            mock_cursor = Mock()
            mock_conn.cursor.return_value = mock_cursor
            mock_cursor.fetchall.return_value = mock_data
            mock_cursor.description = [
                ('date',), ('open_price',), ('high_price',), ('low_price',),
                ('close_price',), ('volume',), ('market_cap',), ('sentiment_score',), ('btc_sentiment_score',)
            ]
            mock_connect.return_value = mock_conn
            
            result = prediction_service.load_historical_data()
            
            assert len(result) == 2
            assert result[0]['close'] == 100500
            assert result[1]['close'] == 101000
    
    def test_load_historical_data_error(self, prediction_service):
        """Test loading historical data with database error"""
        with patch('psycopg2.connect', side_effect=Exception("Database error")):
            result = prediction_service.load_historical_data()
            
            assert result == []
    
    def test_calculate_technical_indicators(self, prediction_service):
        """Test calculating technical indicators"""
        df = pd.DataFrame({
            'date': pd.date_range('2025-07-01', periods=60, freq='D'),
            'close': np.random.randn(60).cumsum() + 100000,
            'volume': np.random.randint(500, 1500, 60)
        })
        
        result = prediction_service.calculate_technical_indicators(df)
        
        assert 'sma_20' in result.columns
        assert 'sma_50' in result.columns
        assert 'daily_volatility' in result.columns
        assert 'daily_change' in result.columns
        assert 'price_change' in result.columns
    
    def test_calculate_technical_indicators_insufficient_data(self, prediction_service):
        """Test technical indicators with insufficient data"""
        df = pd.DataFrame({
            'date': pd.date_range('2025-08-01', periods=10, freq='D'),
            'close': np.random.randn(10) + 100000
        })
        
        result = prediction_service.calculate_technical_indicators(df)
        
        # Should still return dataframe but with NaN values for some indicators
        assert len(result) == 10
        assert 'sma_20' in result.columns
        assert 'sma_50' in result.columns
    
    def test_retrain_model_threshold(self, prediction_service, historical_price_data):
        """Test model retraining when threshold is reached"""
        # Set up initial model
        prediction_service.data_points_since_training = 25  # Above threshold
        
        with patch.object(prediction_service, 'load_historical_data', return_value=historical_price_data), \
             patch.object(prediction_service, 'train_model', return_value=True) as mock_train:
            
            prediction_service.check_retrain_model()
            
            mock_train.assert_called_once()
            assert prediction_service.data_points_since_training == 0
    
    def test_retrain_model_below_threshold(self, prediction_service):
        """Test model retraining when below threshold"""
        prediction_service.data_points_since_training = 10  # Below threshold
        
        with patch.object(prediction_service, 'train_model') as mock_train:
            prediction_service.check_retrain_model()
            
            mock_train.assert_not_called()
    
    def test_process_kafka_message(self, prediction_service):
        """Test processing Kafka message"""
        message_value = json.dumps({
            'close': 100000,
            'sentiment_score': 0.1,
            'btc_sentiment_score': 0.2,
            'date': '2025-08-05'
        })
        
        mock_message = Mock()
        mock_message.value = message_value.encode('utf-8')
        
        with patch.object(prediction_service, 'make_prediction', return_value={'predicted_price': 105000}) as mock_predict, \
             patch.object(prediction_service, 'publish_prediction') as mock_publish:
            
            prediction_service.process_message(mock_message)
            
            mock_predict.assert_called_once()
            mock_publish.assert_called_once()
    
    def test_process_invalid_kafka_message(self, prediction_service):
        """Test processing invalid Kafka message"""
        mock_message = Mock()
        mock_message.value = b"invalid json"
        
        with patch.object(prediction_service, 'make_prediction') as mock_predict:
            prediction_service.process_message(mock_message)
            
            mock_predict.assert_not_called()
    
    def test_health_check_healthy(self, prediction_service):
        """Test health check when service is healthy"""
        prediction_service.model = Mock()  # Model is trained
        prediction_service.last_prediction = {'timestamp': datetime.now()}
        
        health_status = prediction_service.get_health_status()
        
        assert health_status['status'] == 'healthy'
        assert health_status['model_trained'] is True
        assert health_status['last_prediction'] is not None
    
    def test_health_check_unhealthy(self, prediction_service):
        """Test health check when service is unhealthy"""
        prediction_service.model = None  # No model trained
        prediction_service.last_prediction = None
        
        health_status = prediction_service.get_health_status()
        
        assert health_status['status'] == 'unhealthy'
        assert health_status['model_trained'] is False
        assert health_status['last_prediction'] is None


class TestProphetModelIntegration:
    """Test Prophet model integration and predictions"""
    
    @pytest.mark.integration
    def test_prophet_training_with_real_data(self, historical_price_data):
        """Test Prophet model training with realistic data"""
        pytest.skip("Requires Prophet installation and proper environment")
    
    @pytest.mark.integration
    def test_prediction_accuracy(self):
        """Test prediction accuracy with historical validation"""
        pytest.skip("Requires full dataset and validation framework")
    
    @pytest.mark.integration
    def test_model_performance_metrics(self):
        """Test model performance metrics calculation"""
        pytest.skip("Requires validation dataset")


class TestModelServiceAPI:
    """Test the FastAPI endpoints for model service"""
    
    @pytest.fixture
    def client(self):
        """Create test client for FastAPI"""
        from fastapi.testclient import TestClient
        # Import would need to be mocked or actual service imported
        pytest.skip("Requires FastAPI application setup")
    
    def test_health_endpoint(self, client):
        """Test /health endpoint"""
        response = client.get("/health")
        assert response.status_code == 200
        assert "status" in response.json()
    
    def test_latest_prediction_endpoint(self, client):
        """Test /latest endpoint"""
        response = client.get("/latest")
        assert response.status_code in [200, 404]  # 404 if no predictions yet
    
    def test_metrics_endpoint(self, client):
        """Test /metrics endpoint"""
        response = client.get("/metrics")
        assert response.status_code == 200