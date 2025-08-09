#!/usr/bin/env python3
"""
Bootstrap the Kafka topics with historical data so the Prophet model 
can start making predictions immediately.
"""

import psycopg2
import json
import time
import os
from kafka import KafkaProducer
from datetime import datetime

def send_historical_data():
    """Send historical Bitcoin data to Kafka topics in chronological order"""
    
    # Database connection
    db_params = {
        'host': 'localhost',
        'port': 5432,
        'database': 'postgres',
        'user': 'btc_app',
        'password': os.getenv('POSTGRES_PASSWORD', 'btc_secure_password_2024')
    }
    
    # Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    
    try:
        print("Connecting to database...")
        conn = psycopg2.connect(**db_params)
        cursor = conn.cursor()
        
        # Get historical data in chronological order (oldest first)
        query = """
        SELECT date, open_price, high_price, low_price, close_price, volume, market_cap
        FROM btc_price_cache 
        ORDER BY date ASC
        """
        
        cursor.execute(query)
        records = cursor.fetchall()
        
        print(f"Found {len(records)} historical records")
        print("Sending historical data to Kafka topics...")
        
        sent_count = 0
        for record in records:
            date, open_price, high_price, low_price, close_price, volume, market_cap = record
            
            # Create BTC price record
            btc_record = {
                'date': date.strftime('%Y-%m-%d'),
                'open': float(open_price),
                'high': float(high_price),
                'low': float(low_price),
                'close': float(close_price),
                'volume': float(volume),
                'market_cap': float(market_cap) if market_cap else 0,
                'produced_at': datetime.utcnow().isoformat()
            }
            
            # Create enriched features record (what Spark would normally create)
            enriched_record = {
                **btc_record,
                'sentiment_score': 0.0,  # Default sentiment for historical data
                'btc_sentiment_score': 0.0,
                'sma_20': float(close_price),  # Simplified - should be calculated properly
                'sma_50': float(close_price),  # Simplified - should be calculated properly
                'daily_volatility': (float(high_price) - float(low_price)) / float(open_price),
                'daily_change': float(close_price) - float(open_price),
                'price_change': 0.0,
                'news_count': 0
            }
            
            # Send to Kafka topics
            producer.send('btc_price', btc_record)
            producer.send('btc_features', enriched_record)
            
            sent_count += 1
            
            # Print progress every 50 records
            if sent_count % 50 == 0:
                print(f"Sent {sent_count}/{len(records)} records...")
            
            # Small delay to avoid overwhelming the system
            time.sleep(0.1)
        
        # Flush all messages
        producer.flush()
        
        print(f"✅ Successfully sent {sent_count} historical records to Kafka")
        print("🔄 The model service should now start processing historical data")
        
        cursor.close()
        conn.close()
        producer.close()
        
        return True
        
    except Exception as e:
        print(f"❌ Error sending historical data: {e}")
        return False

if __name__ == "__main__":
    print("🚀 Bootstrapping Kafka topics with historical Bitcoin data...")
    print("⏱️  This will take a few minutes to send 367 records...")
    
    success = send_historical_data()
    
    if success:
        print("\n✅ Historical data bootstrap completed!")
        print("💡 The Prophet model should now be able to generate forecasts")
        print("🌐 Check the API: curl http://localhost:8000/latest")
    else:
        print("\n❌ Failed to bootstrap historical data")