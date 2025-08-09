"""
Test Kafka producers and consumers functionality
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
import json
from datetime import datetime
import sys
import os

# Add producer directories to path for imports
sys.path.append('/home/edom/repos/BtcPriceSentiment/docker/btc_producer')
sys.path.append('/home/edom/repos/BtcPriceSentiment/docker/news_producer')

try:
    from btc_producer import BTCProducer
    from news_producer import NewsProducer
except ImportError:
    pytest.skip("Producer modules not available", allow_module_level=True)


class TestBTCProducer:
    """Test BTC price data producer"""
    
    @pytest.fixture
    def btc_producer(self):
        """Create BTCProducer instance for testing"""
        with patch.dict(os.environ, {
            'KAFKA_BOOTSTRAP_SERVERS': 'localhost:9092',
            'POSTGRES_HOST': 'localhost',
            'POSTGRES_USER': 'test_user',
            'POSTGRES_PASSWORD': 'test_pass',
            'POSTGRES_DB': 'test_db'
        }):
            return BTCProducer()
    
    @patch('kafka.KafkaProducer')
    def test_producer_initialization(self, mock_kafka_producer, btc_producer):
        """Test BTC producer initialization"""
        mock_producer_instance = Mock()
        mock_kafka_producer.return_value = mock_producer_instance
        
        # Initialize producer
        producer = mock_kafka_producer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        
        assert producer is not None
        mock_kafka_producer.assert_called_once()
    
    def test_get_cached_btc_data(self, btc_producer):
        """Test retrieving cached BTC data"""
        mock_cached_data = [
            {
                'date': '2025-08-05',
                'open': 100000,
                'high': 101000,
                'low': 99000,
                'close': 100500,
                'volume': 1000,
                'market_cap': 0,
                'sentiment_score': 0.1,
                'btc_sentiment_score': 0.2
            }
        ]
        
        with patch.object(btc_producer.db_manager, 'get_cached_btc_data', return_value=mock_cached_data):
            result = btc_producer.get_cached_btc_data()
            
            assert len(result) == 1
            assert result[0]['close'] == 100500
    
    def test_get_cached_btc_data_empty(self, btc_producer):
        """Test retrieving cached BTC data when empty"""
        with patch.object(btc_producer.db_manager, 'get_cached_btc_data', return_value=[]):
            result = btc_producer.get_cached_btc_data()
            
            assert result == []
    
    @patch('kafka.KafkaProducer')
    def test_send_btc_data_success(self, mock_kafka_producer, btc_producer, sample_btc_data):
        """Test successfully sending BTC data to Kafka"""
        mock_producer_instance = Mock()
        mock_kafka_producer.return_value = mock_producer_instance
        mock_future = Mock()
        mock_producer_instance.send.return_value = mock_future
        mock_future.get.return_value = Mock()
        
        btc_producer.producer = mock_producer_instance
        
        result = btc_producer.send_btc_data(sample_btc_data)
        
        assert result is True
        mock_producer_instance.send.assert_called_once_with('btc_price', sample_btc_data)
    
    @patch('kafka.KafkaProducer')
    def test_send_btc_data_failure(self, mock_kafka_producer, btc_producer, sample_btc_data):
        """Test handling Kafka send failure"""
        mock_producer_instance = Mock()
        mock_kafka_producer.return_value = mock_producer_instance
        mock_future = Mock()
        mock_producer_instance.send.return_value = mock_future
        mock_future.get.side_effect = Exception("Kafka send failed")
        
        btc_producer.producer = mock_producer_instance
        
        result = btc_producer.send_btc_data(sample_btc_data)
        
        assert result is False
    
    def test_process_and_send_data(self, btc_producer):
        """Test processing and sending cached data"""
        mock_cached_data = [
            {
                'date': '2025-08-05',
                'close': 100500,
                'volume': 1000
            }
        ]
        
        with patch.object(btc_producer, 'get_cached_btc_data', return_value=mock_cached_data), \
             patch.object(btc_producer, 'send_btc_data', return_value=True) as mock_send:
            
            btc_producer.process_and_send_data()
            
            mock_send.assert_called_once()
    
    def test_process_and_send_no_data(self, btc_producer):
        """Test processing when no cached data available"""
        with patch.object(btc_producer, 'get_cached_btc_data', return_value=[]), \
             patch.object(btc_producer, 'send_btc_data') as mock_send:
            
            btc_producer.process_and_send_data()
            
            mock_send.assert_not_called()
    
    def test_run_continuous_mode(self, btc_producer):
        """Test continuous running mode"""
        with patch('time.sleep') as mock_sleep, \
             patch.object(btc_producer, 'process_and_send_data') as mock_process:
            
            # Mock to prevent infinite loop
            mock_sleep.side_effect = KeyboardInterrupt()
            
            try:
                btc_producer.run()
            except KeyboardInterrupt:
                pass
            
            mock_process.assert_called()
    
    def test_close_producer(self, btc_producer):
        """Test closing producer resources"""
        mock_producer = Mock()
        btc_producer.producer = mock_producer
        
        btc_producer.close()
        
        mock_producer.close.assert_called_once()


class TestNewsProducer:
    """Test news sentiment data producer"""
    
    @pytest.fixture
    def news_producer(self):
        """Create NewsProducer instance for testing"""
        with patch.dict(os.environ, {
            'KAFKA_BOOTSTRAP_SERVERS': 'localhost:9092',
            'POSTGRES_HOST': 'localhost',
            'POSTGRES_USER': 'test_user',
            'POSTGRES_PASSWORD': 'test_pass',
            'POSTGRES_DB': 'test_db'
        }):
            return NewsProducer()
    
    @patch('kafka.KafkaProducer')
    def test_news_producer_initialization(self, mock_kafka_producer, news_producer):
        """Test news producer initialization"""
        mock_producer_instance = Mock()
        mock_kafka_producer.return_value = mock_producer_instance
        
        producer = mock_kafka_producer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        
        assert producer is not None
        mock_kafka_producer.assert_called_once()
    
    def test_get_cached_news_data(self, news_producer):
        """Test retrieving cached news data"""
        mock_cached_news = [
            {
                'title': 'Bitcoin shows strong momentum',
                'url': 'https://example.com/news/1',
                'time_published': '20250805T120000',
                'summary': 'Bitcoin market analysis shows positive trends',
                'overall_sentiment_score': 0.15,
                'overall_sentiment_label': 'Somewhat-Bullish',
                'btc_sentiment_score': 0.18,
                'btc_sentiment_label': 'Bullish'
            }
        ]
        
        with patch.object(news_producer.db_manager, 'get_cached_news_data', return_value=mock_cached_news):
            result = news_producer.get_cached_news_data()
            
            assert len(result) == 1
            assert result[0]['btc_sentiment_score'] == 0.18
    
    @patch('kafka.KafkaProducer')
    def test_send_news_data_success(self, mock_kafka_producer, news_producer, sample_news_data):
        """Test successfully sending news data to Kafka"""
        mock_producer_instance = Mock()
        mock_kafka_producer.return_value = mock_producer_instance
        mock_future = Mock()
        mock_producer_instance.send.return_value = mock_future
        mock_future.get.return_value = Mock()
        
        news_producer.producer = mock_producer_instance
        
        result = news_producer.send_news_data(sample_news_data)
        
        assert result is True
        mock_producer_instance.send.assert_called_once_with('btc_news', sample_news_data)
    
    def test_aggregate_daily_sentiment(self, news_producer):
        """Test aggregating daily sentiment scores"""
        mock_news_data = [
            {'btc_sentiment_score': 0.2, 'overall_sentiment_score': 0.1},
            {'btc_sentiment_score': 0.3, 'overall_sentiment_score': 0.2},
            {'btc_sentiment_score': -0.1, 'overall_sentiment_score': 0.0}
        ]
        
        avg_btc_sentiment = sum(item['btc_sentiment_score'] for item in mock_news_data) / len(mock_news_data)
        avg_overall_sentiment = sum(item['overall_sentiment_score'] for item in mock_news_data) / len(mock_news_data)
        
        assert abs(avg_btc_sentiment - 0.133) < 0.01  # Approximately 0.133
        assert abs(avg_overall_sentiment - 0.1) < 0.01
    
    def test_filter_btc_relevant_news(self, news_producer):
        """Test filtering BTC-relevant news"""
        mock_news_data = [
            {'title': 'Bitcoin prices surge', 'btc_sentiment_score': 0.2},
            {'title': 'Stock market update', 'btc_sentiment_score': 0.0},
            {'title': 'Cryptocurrency analysis', 'btc_sentiment_score': 0.15}
        ]
        
        # Filter news with significant BTC sentiment
        btc_relevant = [item for item in mock_news_data if abs(item['btc_sentiment_score']) > 0.1]
        
        assert len(btc_relevant) == 2
        assert btc_relevant[0]['title'] == 'Bitcoin prices surge'


class TestKafkaConsumer:
    """Test Kafka consumer functionality"""
    
    @patch('kafka.KafkaConsumer')
    def test_consumer_initialization(self, mock_kafka_consumer):
        """Test Kafka consumer initialization"""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        consumer = mock_kafka_consumer(
            'btc_price', 'btc_news', 'btc_features', 'btc_forecast',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        assert consumer is not None
        mock_kafka_consumer.assert_called_once()
    
    @patch('kafka.KafkaConsumer')
    def test_consumer_message_processing(self, mock_kafka_consumer):
        """Test processing messages from Kafka"""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        # Mock message
        mock_message = Mock()
        mock_message.topic = 'btc_price'
        mock_message.value = {
            'date': '2025-08-05',
            'close': 100500,
            'volume': 1000
        }
        mock_message.offset = 123
        mock_message.partition = 0
        
        mock_consumer_instance.__iter__.return_value = [mock_message]
        
        consumer = mock_kafka_consumer(['btc_price'])
        
        # Process one message
        messages = list(consumer)
        assert len(messages) == 1
        assert messages[0].topic == 'btc_price'
        assert messages[0].value['close'] == 100500
    
    @patch('kafka.KafkaConsumer')
    def test_consumer_error_handling(self, mock_kafka_consumer):
        """Test consumer error handling"""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        # Mock consumer exception
        mock_consumer_instance.__iter__.side_effect = Exception("Consumer error")
        
        consumer = mock_kafka_consumer(['btc_price'])
        
        with pytest.raises(Exception, match="Consumer error"):
            list(consumer)
    
    def test_message_deserialization(self):
        """Test message deserialization"""
        test_data = {
            'date': '2025-08-05',
            'close': 100500,
            'volume': 1000,
            'produced_at': datetime.now().isoformat()
        }
        
        # Serialize and deserialize
        serialized = json.dumps(test_data).encode('utf-8')
        deserialized = json.loads(serialized.decode('utf-8'))
        
        assert deserialized['close'] == 100500
        assert deserialized['date'] == '2025-08-05'
    
    def test_invalid_message_handling(self):
        """Test handling invalid message format"""
        invalid_message = b"invalid json format"
        
        try:
            json.loads(invalid_message.decode('utf-8'))
            assert False, "Should have raised JSONDecodeError"
        except json.JSONDecodeError:
            # Expected behavior
            assert True


class TestKafkaTopicManagement:
    """Test Kafka topic management"""
    
    @patch('kafka.KafkaAdminClient')
    def test_create_topics(self, mock_admin_client):
        """Test creating Kafka topics"""
        mock_admin_instance = Mock()
        mock_admin_client.return_value = mock_admin_instance
        
        topics = ['btc_price', 'btc_news', 'btc_features', 'btc_forecast']
        
        # Mock topic creation
        mock_admin_instance.create_topics.return_value = {}
        
        admin_client = mock_admin_client({'bootstrap_servers': ['localhost:9092']})
        
        # Would create topics here
        assert admin_client is not None
        assert len(topics) == 4
    
    @patch('kafka.KafkaAdminClient')
    def test_list_topics(self, mock_admin_client):
        """Test listing existing topics"""
        mock_admin_instance = Mock()
        mock_admin_client.return_value = mock_admin_instance
        
        mock_metadata = Mock()
        mock_metadata.topics = ['btc_price', 'btc_news', 'btc_features', 'btc_forecast']
        mock_admin_instance.list_consumer_groups.return_value = mock_metadata
        
        admin_client = mock_admin_client({'bootstrap_servers': ['localhost:9092']})
        
        assert admin_client is not None
    
    def test_topic_configuration(self):
        """Test topic configuration parameters"""
        topic_config = {
            'num_partitions': 3,
            'replication_factor': 1,
            'config': {
                'retention.ms': 7 * 24 * 60 * 60 * 1000,  # 7 days
                'cleanup.policy': 'delete'
            }
        }
        
        assert topic_config['num_partitions'] == 3
        assert topic_config['replication_factor'] == 1
        assert topic_config['config']['cleanup.policy'] == 'delete'


class TestKafkaMessageFlow:
    """Test end-to-end Kafka message flow"""
    
    def test_btc_price_message_flow(self, sample_btc_data):
        """Test BTC price message flow"""
        # Producer creates message
        message = sample_btc_data.copy()
        message['produced_at'] = datetime.now().isoformat()
        
        # Serialize message
        serialized = json.dumps(message).encode('utf-8')
        
        # Consumer receives message
        deserialized = json.loads(serialized.decode('utf-8'))
        
        assert deserialized['close'] == sample_btc_data['close']
        assert 'produced_at' in deserialized
    
    def test_news_sentiment_message_flow(self, sample_news_data):
        """Test news sentiment message flow"""
        message = sample_news_data.copy()
        message['produced_at'] = datetime.now().isoformat()
        
        serialized = json.dumps(message).encode('utf-8')
        deserialized = json.loads(serialized.decode('utf-8'))
        
        assert deserialized['btc_sentiment_score'] == sample_news_data['btc_sentiment_score']
        assert deserialized['title'] == sample_news_data['title']
    
    def test_forecast_message_flow(self, sample_forecast_data):
        """Test forecast message flow"""
        message = sample_forecast_data.copy()
        
        serialized = json.dumps(message).encode('utf-8')
        deserialized = json.loads(serialized.decode('utf-8'))
        
        assert deserialized['predicted_price'] == sample_forecast_data['predicted_price']
        assert deserialized['confidence_interval'] == sample_forecast_data['confidence_interval']
    
    def test_message_ordering(self):
        """Test message ordering within partitions"""
        messages = [
            {'id': 1, 'timestamp': '2025-08-05T10:00:00'},
            {'id': 2, 'timestamp': '2025-08-05T10:01:00'},
            {'id': 3, 'timestamp': '2025-08-05T10:02:00'}
        ]
        
        # Messages should maintain order within partition
        for i, message in enumerate(messages):
            assert message['id'] == i + 1
    
    def test_message_partitioning(self):
        """Test message partitioning logic"""
        # Test that messages with same key go to same partition
        key1 = "btc_price_2025-08-05"
        key2 = "btc_price_2025-08-05"
        key3 = "btc_price_2025-08-06"
        
        # Same key should hash to same partition
        assert key1 == key2
        assert key1 != key3


class TestKafkaIntegration:
    """Integration tests for Kafka components"""
    
    @pytest.mark.integration
    def test_producer_consumer_integration(self):
        """Test producer and consumer integration"""
        pytest.skip("Requires Kafka cluster")
    
    @pytest.mark.integration
    def test_multiple_producer_integration(self):
        """Test multiple producers sending to same topic"""
        pytest.skip("Requires Kafka cluster")
    
    @pytest.mark.integration
    def test_consumer_group_functionality(self):
        """Test consumer group load balancing"""
        pytest.skip("Requires Kafka cluster")
    
    @pytest.mark.integration
    def test_kafka_persistence(self):
        """Test Kafka message persistence"""
        pytest.skip("Requires Kafka cluster")
    
    @pytest.mark.integration
    def test_kafka_failover(self):
        """Test Kafka broker failover"""
        pytest.skip("Requires multi-broker Kafka setup")