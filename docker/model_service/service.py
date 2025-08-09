import os
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import logging
from threading import Thread
import time
import psycopg2

from fastapi import FastAPI, HTTPException
from kafka import KafkaConsumer, KafkaProducer
from prophet import Prophet
import joblib

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="BTC Forecast Service", version="1.0.0")

class BTCModelService:
    def __init__(self):
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.model = None
        self.latest_features = None
        self.latest_forecast = None
        self.feature_history = []
        self.consumer = None
        self.producer = None
        self.kafka_connected = False
        
        # Load historical data first
        self.load_historical_data()
        
        # Initialize Kafka connections after a delay to allow Kafka to start
        self.init_kafka_connections()
        
        # Initialize simple model
        self.initialize_model()
        
        # Check for fresh API data and generate startup prediction
        self.check_and_update_latest_data()
    
    def init_kafka_connections(self):
        """Initialize Kafka connections with retry logic"""
        max_retries = 30
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                logger.info(f"Attempting to connect to Kafka (attempt {attempt + 1}/{max_retries})")
                
                # Test connection first
                from kafka import KafkaConsumer
                test_consumer = KafkaConsumer(
                    bootstrap_servers=[self.kafka_servers],
                    consumer_timeout_ms=5000
                )
                test_consumer.close()
                
                # Initialize actual connections
                self.consumer = KafkaConsumer(
                    'btc_features',
                    bootstrap_servers=[self.kafka_servers],
                    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                    auto_offset_reset='latest'
                )
                
                self.producer = KafkaProducer(
                    bootstrap_servers=[self.kafka_servers],
                    value_serializer=lambda x: json.dumps(x).encode('utf-8')
                )
                
                self.kafka_connected = True
                logger.info("Successfully connected to Kafka")
                
                # Start background consumer
                self.consumer_thread = Thread(target=self.consume_features, daemon=True)
                self.consumer_thread.start()
                
                break
                
            except Exception as e:
                logger.warning(f"Failed to connect to Kafka (attempt {attempt + 1}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    logger.error("Failed to connect to Kafka after all retries")
    
    def initialize_model(self):
        """Initialize a simple Prophet model"""
        try:
            self.model = Prophet(
                changepoint_prior_scale=0.1,  # Higher for daily data
                seasonality_prior_scale=10,
                holidays_prior_scale=10,
                daily_seasonality=False,  # Not relevant for daily data
                weekly_seasonality=True,  # Weekly patterns in crypto
                yearly_seasonality=True,  # Annual cycles
                seasonality_mode='multiplicative'  # Better for price data
            )
            
            # Add custom regressors for daily sentiment and technical indicators
            self.model.add_regressor('sentiment_score')
            self.model.add_regressor('btc_sentiment_score')
            self.model.add_regressor('sma_20')
            self.model.add_regressor('sma_50')  # Added 50-day MA
            self.model.add_regressor('daily_volatility')  # Daily volatility indicator
            
            logger.info("Daily forecasting model initialized successfully")
        except Exception as e:
            logger.error(f"Error initializing model: {e}")
    
    def load_historical_data(self):
        """Load historical Bitcoin data from database to jumpstart the model"""
        try:
            # Database connection parameters
            db_params = {
                'host': os.getenv('POSTGRES_HOST', 'postgres'),
                'port': os.getenv('POSTGRES_PORT', '5432'),
                'database': os.getenv('POSTGRES_DB', 'postgres'),
                'user': os.getenv('POSTGRES_USER', 'btc_app'),
                'password': os.getenv('POSTGRES_PASSWORD', 'btc_secure_password_2024')
            }
            
            logger.info("Loading historical data from database...")
            conn = psycopg2.connect(**db_params)
            cursor = conn.cursor()
            
            # Get historical data in chronological order
            query = """
            SELECT date, open_price, high_price, low_price, close_price, volume, market_cap
            FROM btc_price_cache 
            ORDER BY date ASC
            """
            
            cursor.execute(query)
            records = cursor.fetchall()
            
            logger.info(f"Found {len(records)} historical records")
            
            # Convert to feature format
            for record in records:
                date, open_price, high_price, low_price, close_price, volume, market_cap = record
                
                # Create feature record similar to what Spark would produce
                features = {
                    'date': date.strftime('%Y-%m-%d'),
                    'open': float(open_price),
                    'high': float(high_price),
                    'low': float(low_price),
                    'close': float(close_price),
                    'volume': float(volume),
                    'market_cap': float(market_cap) if market_cap else 0,
                    'sentiment_score': 0.0,  # Default for historical data
                    'btc_sentiment_score': 0.0,
                    'sma_20': float(close_price),  # Simplified
                    'sma_50': float(close_price),  # Simplified
                    'daily_volatility': (float(high_price) - float(low_price)) / float(open_price),
                    'daily_change': float(close_price) - float(open_price),
                    'price_change': 0.0,
                    'news_count': 0,
                    'produced_at': datetime.now().isoformat()
                }
                
                self.feature_history.append(features)
            
            # Keep only last 100 records for training (about 3 months)
            if len(self.feature_history) > 100:
                self.feature_history = self.feature_history[-100:]
            
            logger.info(f"Loaded {len(self.feature_history)} historical features for model training")
            
            # Set the latest features to the most recent record
            if self.feature_history:
                self.latest_features = self.feature_history[-1]
                
                # Generate initial forecast
                if len(self.feature_history) >= 20:
                    forecast = self.generate_forecast(self.latest_features)
                    if forecast:
                        self.latest_forecast = forecast
                        logger.info(f"Generated initial forecast: ${forecast['predicted_price']:.2f}")
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            logger.error(f"Error loading historical data: {e}")
            logger.info("Continuing without historical data - will wait for streaming data")
    
    def check_and_update_latest_data(self):
        """Check if we need to fetch fresh data and generate startup prediction"""
        try:
            logger.info("Checking for latest data and generating startup prediction...")
            
            # Check data freshness
            self.check_data_freshness_and_update()
            
            # If we have historical data and a trained model, generate a prediction
            if len(self.feature_history) >= 20 and self.model:
                logger.info("Sufficient historical data available for prediction")
                
                # Train the model if not already trained
                self.train_model_if_needed()
                
                # Get the latest features
                latest_features = self.feature_history[-1] if self.feature_history else None
                
                if latest_features:
                    # Generate forecast with current latest data
                    forecast = self.generate_forecast(latest_features)
                    if forecast:
                        self.latest_forecast = forecast
                        logger.info(f"✅ Startup prediction generated: ${forecast['predicted_price']:.2f}")
                        logger.info(f"   Current price: ${forecast['current_price']:.2f}")
                        logger.info(f"   Confidence interval: ±${forecast['confidence_interval']:.2f}")
                    else:
                        logger.warning("Failed to generate startup prediction")
                else:
                    logger.warning("No latest features available for prediction")
            else:
                logger.warning(f"Insufficient data for prediction (need 20+, have {len(self.feature_history)})")
                
        except Exception as e:
            logger.error(f"Error in startup prediction check: {e}")
    
    def train_model_if_needed(self):
        """Train the model if it hasn't been trained yet"""
        try:
            if not hasattr(self.model, 'history_') or self.model.history_ is None:
                logger.info("Training model with historical data...")
                training_data = self.prepare_training_data()
                if training_data is not None and len(training_data) >= 20:
                    self.model.fit(training_data)
                    logger.info(f"Model trained successfully with {len(training_data)} data points")
                else:
                    logger.warning("Insufficient training data")
        except Exception as e:
            logger.error(f"Error training model: {e}")
    
    def check_data_freshness_and_update(self):
        """Check if database data is fresh, if not trigger API scheduler"""
        try:
            from datetime import datetime, timedelta
            import requests
            
            # Get the most recent data timestamp
            if self.feature_history:
                latest_date_str = self.feature_history[-1].get('date')
                latest_date = datetime.strptime(latest_date_str, '%Y-%m-%d')
                current_date = datetime.now()
                
                # If data is older than 1 day, we might want fresh data
                if (current_date - latest_date).days >= 1:
                    logger.info(f"Data is {(current_date - latest_date).days} days old, checking for fresh data")
                    
                    # Try to trigger the API scheduler to fetch fresh data
                    try:
                        # This could trigger a manual API fetch through the scheduler service
                        # For now, we'll just log that fresh data might be needed
                        logger.info("Consider triggering fresh data fetch from API scheduler")
                    except Exception as api_error:
                        logger.warning(f"Could not trigger fresh data fetch: {api_error}")
                else:
                    logger.info(f"Data is fresh (last updated: {latest_date_str})")
            
        except Exception as e:
            logger.warning(f"Error checking data freshness: {e}")
    
    def consume_features(self):
        """Background task to consume features from Kafka"""
        logger.info("Starting feature consumer...")
        
        while True:
            try:
                for message in self.consumer:
                    features = message.value
                    self.latest_features = features
                    self.feature_history.append(features)
                    
                    # Keep only last 100 records for training
                    if len(self.feature_history) > 100:
                        self.feature_history = self.feature_history[-100:]
                    
                    # Generate forecast if we have enough data
                    if len(self.feature_history) >= 20:
                        forecast = self.generate_forecast(features)
                        if forecast:
                            self.latest_forecast = forecast
                            # Send forecast to Kafka
                            self.producer.send('btc_forecast', forecast)
                            logger.info(f"Generated forecast: {forecast['predicted_price']:.2f}")
                    
            except Exception as e:
                logger.error(f"Error in feature consumer: {e}")
                time.sleep(5)
    
    def prepare_training_data(self) -> Optional[pd.DataFrame]:
        """Prepare daily data for Prophet training"""
        if len(self.feature_history) < 30:  # Need more days for daily model
            return None
        
        try:
            df = pd.DataFrame(self.feature_history)
            
            # Convert date to datetime for daily data
            df['ds'] = pd.to_datetime(df['date'], errors='coerce')
            df['y'] = df['close']
            
            # Fill missing values with appropriate defaults
            df['sentiment_score'] = df['sentiment_score'].fillna(0)
            df['btc_sentiment_score'] = df['btc_sentiment_score'].fillna(0)
            df['daily_volatility'] = df['daily_volatility'].fillna(0.02)  # Default 2% volatility
            
            # Remove rows with invalid dates
            df = df.dropna(subset=['ds', 'y'])
            
            # Sort by date for time series
            df = df.sort_values('ds')
            
            # Calculate moving averages properly
            df['sma_20'] = df['y'].rolling(window=20, min_periods=1).mean()
            df['sma_50'] = df['y'].rolling(window=50, min_periods=1).mean()
            
            return df[['ds', 'y', 'sentiment_score', 'btc_sentiment_score', 'sma_20', 'sma_50', 'daily_volatility']]
            
        except Exception as e:
            logger.error(f"Error preparing training data: {e}")
            return None
    
    def retrain_model(self):
        """Retrain the model with recent data"""
        training_data = self.prepare_training_data()
        if training_data is None or len(training_data) < 10:
            logger.warning("Insufficient data for retraining")
            return False
        
        try:
            self.model.fit(training_data)
            logger.info(f"Model retrained with {len(training_data)} data points")
            return True
        except Exception as e:
            logger.error(f"Error retraining model: {e}")
            return False
    
    def generate_forecast(self, current_features: Dict) -> Optional[Dict]:
        """Generate daily forecast using current features"""
        if not self.model or not current_features:
            return None
        
        try:
            # Retrain model less frequently for daily data
            if len(self.feature_history) % 7 == 0:  # Retrain weekly
                self.retrain_model()
            
            # Create future dataframe for next day prediction
            current_date = pd.to_datetime(current_features.get('date'))
            if pd.isna(current_date):
                current_date = pd.Timestamp.now().normalize()
            
            # Predict next day's price
            future_date = current_date + timedelta(days=1)
            
            future_df = pd.DataFrame({
                'ds': [future_date],
                'sentiment_score': [current_features.get('sentiment_score', 0)],
                'btc_sentiment_score': [current_features.get('btc_sentiment_score', 0)],
                'sma_20': [current_features.get('sma_20', current_features.get('close', 0))],
                'sma_50': [current_features.get('sma_50', current_features.get('close', 0))],
                'daily_volatility': [current_features.get('daily_volatility', 0.02)]
            })
            
            # Generate forecast
            forecast = self.model.predict(future_df)
            
            prediction = {
                'date': future_date.strftime('%Y-%m-%d'),
                'current_price': current_features.get('close', 0),
                'predicted_price': float(forecast['yhat'].iloc[0]),
                'lower_bound': float(forecast['yhat_lower'].iloc[0]),
                'upper_bound': float(forecast['yhat_upper'].iloc[0]),
                'confidence_interval': float(forecast['yhat_upper'].iloc[0] - forecast['yhat_lower'].iloc[0]),
                'sentiment_score': current_features.get('sentiment_score', 0),
                'btc_sentiment_score': current_features.get('btc_sentiment_score', 0),
                'forecast_horizon': '1_day',
                'generated_at': datetime.utcnow().isoformat()
            }
            
            return prediction
            
        except Exception as e:
            logger.error(f"Error generating forecast: {e}")
            return None

# Global service instance - initialized lazily
model_service = None

def get_model_service():
    """Get or create the model service instance"""
    global model_service
    if model_service is None:
        model_service = BTCModelService()
    return model_service

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    try:
        service = get_model_service()
        return {
            "status": "healthy",
            "model_initialized": service.model is not None,
            "model_trained": hasattr(service.model, 'history_') and service.model.history_ is not None,
            "kafka_connected": service.kafka_connected,
            "features_received": len(service.feature_history),
            "prediction_ready": service.latest_forecast is not None,
            "latest_features_time": service.latest_features.get('timestamp') if service.latest_features else None,
            "latest_prediction_time": service.latest_forecast.get('generated_at') if service.latest_forecast else None
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "error": str(e),
            "model_initialized": False,
            "kafka_connected": False
        }

@app.get("/latest")
async def get_latest_forecast():
    """Get the latest forecast"""
    service = get_model_service()
    if not service.latest_forecast:
        raise HTTPException(status_code=404, detail="No forecast available yet")
    
    return service.latest_forecast

@app.get("/features")
async def get_latest_features():
    """Get the latest features"""
    service = get_model_service()
    if not service.latest_features:
        raise HTTPException(status_code=404, detail="No features available yet")
    
    return service.latest_features

@app.post("/retrain")
async def trigger_retrain():
    """Manually trigger model retraining"""
    service = get_model_service()
    success = service.retrain_model()
    if success:
        return {"status": "Model retrained successfully"}
    else:
        raise HTTPException(status_code=400, detail="Failed to retrain model")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)