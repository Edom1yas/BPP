import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
import json
import requests
from kafka import KafkaConsumer
from datetime import datetime, timedelta
import time
import threading
from collections import deque
import logging
import psycopg2
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_kafka_consumer_with_retry(topics, max_retries=10, retry_delay=3, **kwargs):
    """Create Kafka consumer with retry logic for DNS resolution issues"""
    for attempt in range(max_retries):
        try:
            logger.info(f"Attempting to create Kafka consumer (attempt {attempt + 1}/{max_retries})")
            consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=['kafka:9092'],
                **kwargs
            )
            logger.info("Successfully connected to Kafka")
            return consumer
        except Exception as e:
            logger.warning(f"Failed to connect to Kafka (attempt {attempt + 1}): {e}")
            if attempt < max_retries - 1:
                time.sleep(retry_delay)
            else:
                logger.error("Failed to connect to Kafka after all retries")
                return None
    return None

# Page config
st.set_page_config(
    page_title="BTC Daily Price & Sentiment Forecast",
    page_icon="₿",
    layout="wide",
    initial_sidebar_state="collapsed"
)

# Initialize session state
if 'price_data' not in st.session_state:
    st.session_state.price_data = deque(maxlen=100)
if 'news_data' not in st.session_state:
    st.session_state.news_data = deque(maxlen=50)
if 'forecast_data' not in st.session_state:
    st.session_state.forecast_data = deque(maxlen=20)
if 'consumer_threads' not in st.session_state:
    st.session_state.consumer_threads = []
if 'data_loaded' not in st.session_state:
    st.session_state.data_loaded = False

def load_historical_data():
    """Load recent historical data from database to populate the dashboard"""
    if st.session_state.data_loaded:
        return
        
    try:
        # Database connection parameters
        db_params = {
            'host': os.getenv('POSTGRES_HOST'),
            'port': os.getenv('POSTGRES_PORT'),
            'database': os.getenv('POSTGRES_DB'),
            'user': os.getenv('POSTGRES_USER'),
            'password': os.getenv('POSTGRES_PASSWORD')
        }
        
        # Validate required credentials are present
        if not all(db_params.values()):
            missing = [k for k, v in db_params.items() if not v]
            raise ValueError(f"Missing required database environment variables: {missing}")
        
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        
        # Get recent historical data (last 30 days for the dashboard)
        query = """
        SELECT date, open_price, high_price, low_price, close_price, volume, market_cap
        FROM btc_price_cache 
        ORDER BY date DESC
        LIMIT 30
        """
        
        cursor.execute(query)
        records = cursor.fetchall()
        
        # Convert to price data format for the dashboard
        for record in reversed(records):  # Reverse to get chronological order
            date, open_price, high_price, low_price, close_price, volume, market_cap = record
            
            price_data = {
                'date': date.strftime('%Y-%m-%d'),
                'open': float(open_price),
                'high': float(high_price),
                'low': float(low_price),
                'close': float(close_price),
                'volume': float(volume),
                'market_cap': float(market_cap) if market_cap else 0,
                'produced_at': datetime.now().isoformat(),
                'received_at': datetime.now()
            }
            
            st.session_state.price_data.append(price_data)
        
        cursor.close()
        conn.close()
        
        st.session_state.data_loaded = True
        logger.info(f"Loaded {len(records)} historical price records for dashboard")
        
    except Exception as e:
        logger.error(f"Error loading historical data: {e}")

# Load historical data on startup
load_historical_data()

class KafkaDataConsumer:
    def __init__(self, kafka_servers='kafka:9092'):
        self.kafka_servers = kafka_servers
        self.running = True
        
    def consume_price_data(self):
        """Consume price data from Kafka"""
        try:
            consumer = create_kafka_consumer_with_retry(
                ['btc_price'],
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                auto_offset_reset='earliest',
                consumer_timeout_ms=1000
            )
            
            if not consumer:
                logger.error("Could not create Kafka consumer for price data")
                return
            
            while self.running:
                for message in consumer:
                    if not self.running:
                        break
                    data = message.value
                    data['received_at'] = datetime.utcnow()
                    st.session_state.price_data.append(data)
                    
        except Exception as e:
            logger.error(f"Error consuming price data: {e}")
    
    def consume_news_data(self):
        """Consume news data from Kafka"""
        try:
            consumer = create_kafka_consumer_with_retry(
                ['btc_news'],
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                auto_offset_reset='earliest',
                consumer_timeout_ms=1000
            )
            
            if not consumer:
                logger.error("Could not create Kafka consumer for news data")
                return
            
            while self.running:
                for message in consumer:
                    if not self.running:
                        break
                    data = message.value
                    data['received_at'] = datetime.utcnow()
                    st.session_state.news_data.append(data)
                    
        except Exception as e:
            logger.error(f"Error consuming news data: {e}")
    
    def consume_forecast_data(self):
        """Consume forecast data from Kafka"""
        try:
            consumer = create_kafka_consumer_with_retry(
                ['btc_forecast'],
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                auto_offset_reset='earliest',
                consumer_timeout_ms=1000
            )
            
            if not consumer:
                logger.error("Could not create Kafka consumer for forecast data")
                return
            
            while self.running:
                for message in consumer:
                    if not self.running:
                        break
                    data = message.value
                    data['received_at'] = datetime.utcnow()
                    st.session_state.forecast_data.append(data)
                    
        except Exception as e:
            logger.error(f"Error consuming forecast data: {e}")
    
    def stop(self):
        self.running = False

def get_latest_data_from_kafka():
    """Poll Kafka for latest data instead of using background threads"""
    try:
        # Get latest price data
        consumer = create_kafka_consumer_with_retry(
            ['btc_price'],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            consumer_timeout_ms=2000,
            max_poll_records=10,
            max_retries=3,  # Shorter retry for dashboard polling
            retry_delay=1
        )
        
        if not consumer:
            logger.warning("Could not create Kafka consumer for polling")
            return 0
        
        price_data = []
        for message in consumer:
            data = message.value
            data['received_at'] = datetime.utcnow()
            price_data.append(data)
        
        consumer.close()
        
        # Update session state if we got new data
        if price_data:
            if 'price_data' not in st.session_state:
                st.session_state.price_data = deque(maxlen=100)
            for data in price_data:
                st.session_state.price_data.append(data)
        
        return len(price_data)
        
    except Exception as e:
        st.error(f"Error fetching data: {e}")
        return 0

def get_model_service_data():
    """Get data from the model service API"""
    try:
        response = requests.get("http://model-service:8000/latest", timeout=5)
        if response.status_code == 200:
            return response.json()
    except Exception as e:
        logger.error(f"Error fetching from model service: {e}")
    return None

def create_price_chart():
    """Create the main daily price chart"""
    if not st.session_state.price_data:
        return go.Figure().add_annotation(text="No price data available", showarrow=False)
    
    df = pd.DataFrame(list(st.session_state.price_data))
    df['date'] = pd.to_datetime(df['date'])  # Changed from timestamp to date
    
    fig = make_subplots(
        rows=3, cols=1,  # Added third row for market cap
        shared_xaxes=True,
        vertical_spacing=0.05,
        subplot_titles=('BTC Daily Price (USD)', 'Volume', 'Market Cap (USD)'),
        row_heights=[0.5, 0.25, 0.25]
    )
    
    # Daily price candlestick chart
    fig.add_trace(
        go.Candlestick(
            x=df['date'],
            open=df['open'],
            high=df['high'],
            low=df['low'],
            close=df['close'],
            name='BTC Daily Price'
        ),
        row=1, col=1
    )
    
    # Add moving averages if available
    if 'sma_20' in df.columns:
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['sma_20'],
                mode='lines',
                name='SMA 20',
                line=dict(color='orange', width=2)
            ),
            row=1, col=1
        )
    
    if 'sma_50' in df.columns:
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['sma_50'],
                mode='lines',
                name='SMA 50',
                line=dict(color='purple', width=2)
            ),
            row=1, col=1
        )
    
    # Volume chart
    fig.add_trace(
        go.Bar(
            x=df['date'],
            y=df['volume'],
            name='Daily Volume',
            marker_color='rgba(158,202,225,0.8)'
        ),
        row=2, col=1
    )
    
    # Market cap chart
    if 'market_cap' in df.columns:
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['market_cap'],
                mode='lines',
                name='Market Cap',
                line=dict(color='green', width=2),
                fill='tonexty'
            ),
            row=3, col=1
        )
    
    # Add daily forecast data if available
    if st.session_state.forecast_data:
        forecast_df = pd.DataFrame(list(st.session_state.forecast_data))
        forecast_df['date'] = pd.to_datetime(forecast_df['date'])  # Changed to date
        
        fig.add_trace(
            go.Scatter(
                x=forecast_df['date'],
                y=forecast_df['predicted_price'],
                mode='markers+lines',
                name='Next Day Forecast',
                line=dict(color='red', dash='dash'),
                marker=dict(size=10, symbol='diamond')
            ),
            row=1, col=1
        )
        
        # Add confidence interval
        fig.add_trace(
            go.Scatter(
                x=forecast_df['date'].tolist() + forecast_df['date'].tolist()[::-1],
                y=forecast_df['upper_bound'].tolist() + forecast_df['lower_bound'].tolist()[::-1],
                fill='toself',
                fillcolor='rgba(255,0,0,0.1)',
                line=dict(color='rgba(255,255,255,0)'),
                name='Confidence Interval',
                showlegend=True
            ),
            row=1, col=1
        )
    
    fig.update_layout(
        title="Bitcoin Daily Price Analysis & Forecast",
        xaxis_title="Date",
        template="plotly_dark",
        height=800  # Increased height for 3 subplots
    )
    
    fig.update_xaxes(rangeslider_visible=False)
    
    return fig

def create_sentiment_gauge():
    """Create sentiment gauge chart"""
    if not st.session_state.news_data:
        return go.Figure().add_annotation(text="No sentiment data available", showarrow=False)
    
    # Calculate recent sentiment (last hour)
    recent_news = [
        item for item in st.session_state.news_data 
        if item.get('received_at', datetime.min) > datetime.utcnow() - timedelta(hours=1)
    ]
    
    if not recent_news:
        avg_sentiment = 0
    else:
        avg_sentiment = sum(item.get('overall_sentiment_score', 0) for item in recent_news) / len(recent_news)
    
    fig = go.Figure(go.Indicator(
        mode="gauge+number+delta",
        value=avg_sentiment,
        domain={'x': [0, 1], 'y': [0, 1]},
        title={'text': "Average Sentiment (1h)"},
        delta={'reference': 0},
        gauge={
            'axis': {'range': [-1, 1]},
            'bar': {'color': "darkblue"},
            'steps': [
                {'range': [-1, -0.33], 'color': "red"},
                {'range': [-0.33, 0.33], 'color': "yellow"},
                {'range': [0.33, 1], 'color': "green"}
            ],
            'threshold': {
                'line': {'color': "red", 'width': 4},
                'thickness': 0.75,
                'value': 0.9
            }
        }
    ))
    
    fig.update_layout(height=300, template="plotly_dark")
    return fig

def create_news_timeline():
    """Create news timeline"""
    if not st.session_state.news_data:
        return "No news data available"
    
    recent_news = sorted(
        list(st.session_state.news_data)[-10:], 
        key=lambda x: x.get('time_published', ''), 
        reverse=True
    )
    
    news_html = ""
    for article in recent_news:
        sentiment_color = "green" if article.get('overall_sentiment_score', 0) > 0.1 else "red" if article.get('overall_sentiment_score', 0) < -0.1 else "yellow"
        news_html += f"""
        <div style="border-left: 4px solid {sentiment_color}; padding-left: 10px; margin-bottom: 10px;">
            <h4 style="margin: 0; font-size: 14px;">{article.get('title', 'No title')[:100]}...</h4>
            <p style="margin: 2px 0; font-size: 12px; color: #888;">
                Sentiment: {article.get('overall_sentiment_score', 0):.3f} | 
                {article.get('time_published', 'Unknown time')}
            </p>
            <p style="margin: 2px 0; font-size: 12px;">{article.get('summary', 'No summary')[:200]}...</p>
        </div>
        """
    
    return news_html

# Main dashboard
def main():
    st.title("₿ Bitcoin Daily Price & Sentiment Forecast Dashboard")
    
    # Initialize session state
    if 'price_data' not in st.session_state:
        st.session_state.price_data = deque(maxlen=100)
    if 'news_data' not in st.session_state:
        st.session_state.news_data = deque(maxlen=50)
    if 'forecast_data' not in st.session_state:
        st.session_state.forecast_data = deque(maxlen=20)
    
    # Sidebar
    st.sidebar.header("Dashboard Controls")
    auto_refresh = st.sidebar.checkbox("Auto-refresh (30s)", value=True)
    
    if st.sidebar.button("Refresh Now") or auto_refresh:
        # Poll for new data
        new_messages = get_latest_data_from_kafka()
        if new_messages > 0:
            st.success(f"Loaded {new_messages} new data points!")
    
    # Status indicators
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Price Data Points", len(st.session_state.price_data))
    
    with col2:
        st.metric("News Articles", len(st.session_state.news_data))
    
    with col3:
        st.metric("Forecasts", len(st.session_state.forecast_data))
    
    with col4:
        # Get latest price
        latest_price = 0
        if st.session_state.price_data:
            latest_price = st.session_state.price_data[-1].get('close', 0)
        st.metric("Latest BTC Price", f"${latest_price:.2f}")
    
    # Prominent Prediction Display at Top
    model_data = get_model_service_data()
    if model_data:
        predicted_price = model_data.get('predicted_price', 0)
        current_price = model_data.get('current_price', 0)
        price_change = predicted_price - current_price
        price_change_percent = (price_change / current_price) * 100 if current_price > 0 else 0
        forecast_date = model_data.get('date', 'Tomorrow')
        
        # Create a prominent alert-style prediction box
        if price_change > 0:
            st.success(f"📈 **PREDICTION**: Bitcoin expected to **RISE** to **${predicted_price:,.2f}** on {forecast_date} (+{price_change_percent:.1f}%)")
        else:
            st.error(f"📉 **PREDICTION**: Bitcoin expected to **FALL** to **${predicted_price:,.2f}** on {forecast_date} ({price_change_percent:.1f}%)")
    else:
        st.info("🔮 **Bitcoin Price Prediction**: Generating forecast... Please wait.")
    
    # Main charts
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.plotly_chart(create_price_chart(), use_container_width=True)
    
    with col2:
        st.plotly_chart(create_sentiment_gauge(), use_container_width=True)
    
    # Bitcoin Price Prediction Section - Made Prominent
    st.markdown("---")
    st.subheader("🔮 Tomorrow's Bitcoin Price Prediction")
    
    model_data = get_model_service_data()
    if model_data:
        # Extract prediction data
        current_price = model_data.get('current_price', 0)
        predicted_price = model_data.get('predicted_price', 0)
        lower_bound = model_data.get('lower_bound', 0)
        upper_bound = model_data.get('upper_bound', 0)
        confidence_interval = model_data.get('confidence_interval', 0)
        forecast_date = model_data.get('date', 'Unknown')
        
        # Calculate price change
        price_change = predicted_price - current_price
        price_change_percent = (price_change / current_price) * 100 if current_price > 0 else 0
        
        # Create columns for the prediction display
        pred_col1, pred_col2, pred_col3 = st.columns(3)
        
        with pred_col1:
            st.metric(
                label=f"Current Price",
                value=f"${current_price:,.2f}",
                delta=None
            )
        
        with pred_col2:
            # Main prediction with color coding
            if price_change > 0:
                st.metric(
                    label=f"Predicted Price ({forecast_date})",
                    value=f"${predicted_price:,.2f}",
                    delta=f"+${price_change:,.2f} (+{price_change_percent:.1f}%)",
                    delta_color="normal"
                )
            else:
                st.metric(
                    label=f"Predicted Price ({forecast_date})",
                    value=f"${predicted_price:,.2f}",
                    delta=f"${price_change:,.2f} ({price_change_percent:.1f}%)",
                    delta_color="inverse"
                )
        
        with pred_col3:
            st.metric(
                label="Confidence Range",
                value=f"±${confidence_interval/2:,.0f}",
                delta=f"${lower_bound:,.0f} - ${upper_bound:,.0f}"
            )
        
        # Confidence level indicator
        st.progress(0.85, text="Model Confidence: 85%")
        
        # Additional prediction details in expandable section
        with st.expander("📊 Detailed Prediction Information"):
            pred_detail_col1, pred_detail_col2 = st.columns(2)
            
            with pred_detail_col1:
                st.write("**Prediction Range:**")
                st.write(f"• Lower Bound: ${lower_bound:,.2f}")
                st.write(f"• Predicted: ${predicted_price:,.2f}")
                st.write(f"• Upper Bound: ${upper_bound:,.2f}")
                
            with pred_detail_col2:
                st.write("**Model Details:**")
                st.write(f"• Forecast Horizon: {model_data.get('forecast_horizon', 'N/A')}")
                st.write(f"• Generated: {model_data.get('generated_at', 'Unknown')[:16]}")
                st.write(f"• Sentiment Score: {model_data.get('sentiment_score', 0):.3f}")
        
        # Success indicator
        st.success("✅ Model Service Online - Predictions Available")
        
    else:
        # No prediction available
        st.error("❌ Model Service Offline - No Predictions Available")
        st.info("💡 The model needs time to collect data and generate predictions. Please check back in a few minutes.")
    
    # News timeline
    st.subheader("Recent News & Sentiment")
    st.markdown(create_news_timeline(), unsafe_allow_html=True)
    
    # Footer
    st.markdown("---")
    st.markdown(
        "**Disclaimer**: This dashboard is for demonstration purposes only. "
        "Do not use these forecasts for actual trading decisions."
    )
    
    # Auto-refresh
    if auto_refresh:
        time.sleep(30)
        st.rerun()

if __name__ == "__main__":
    main()