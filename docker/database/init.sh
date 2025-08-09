#!/bin/bash
# Database initialization script for BTC Price Sentiment project
# This script runs after PostgreSQL starts and creates the application user and schema

set -e

# Wait for PostgreSQL to be ready
until pg_isready -h localhost -p 5432 -U "$POSTGRES_USER"; do
    echo "Waiting for PostgreSQL to be ready..."
    sleep 2
done

# Connect to PostgreSQL and run initialization
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- Create extensions
    CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
    
    -- Table for caching BTC price data
    CREATE TABLE IF NOT EXISTS btc_price_cache (
        id SERIAL PRIMARY KEY,
        date DATE NOT NULL UNIQUE,
        open_price DECIMAL(12, 2) NOT NULL,
        high_price DECIMAL(12, 2) NOT NULL,
        low_price DECIMAL(12, 2) NOT NULL,
        close_price DECIMAL(12, 2) NOT NULL,
        volume DECIMAL(15, 2) NOT NULL,
        market_cap DECIMAL(20, 2),
        api_fetched_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    -- Table for caching news sentiment data
    CREATE TABLE IF NOT EXISTS news_cache (
        id SERIAL PRIMARY KEY,
        title TEXT NOT NULL,
        url TEXT NOT NULL UNIQUE,
        time_published TIMESTAMP WITH TIME ZONE,
        summary TEXT,
        overall_sentiment_score DECIMAL(4, 3),
        overall_sentiment_label VARCHAR(20),
        btc_sentiment_score DECIMAL(4, 3),
        btc_sentiment_label VARCHAR(20),
        api_fetched_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    -- Table for tracking API fetch schedules
    CREATE TABLE IF NOT EXISTS api_fetch_log (
        id SERIAL PRIMARY KEY,
        endpoint VARCHAR(50) NOT NULL,
        fetch_time TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        success BOOLEAN NOT NULL DEFAULT TRUE,
        error_message TEXT,
        records_fetched INTEGER DEFAULT 0
    );

    -- Indexes for performance
    CREATE INDEX IF NOT EXISTS idx_btc_price_date ON btc_price_cache(date DESC);
    CREATE INDEX IF NOT EXISTS idx_news_time_published ON news_cache(time_published DESC);
    CREATE INDEX IF NOT EXISTS idx_news_api_fetched ON news_cache(api_fetched_at DESC);
    CREATE INDEX IF NOT EXISTS idx_fetch_log_endpoint_time ON api_fetch_log(endpoint, fetch_time DESC);

    -- Create application user if it doesn't exist
    DO \$\$
    BEGIN
       IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'btc_app') THEN
          CREATE USER btc_app WITH PASSWORD '$POSTGRES_PASSWORD';
       END IF;
    END
    \$\$;

    -- Grant permissions
    GRANT ALL PRIVILEGES ON DATABASE $POSTGRES_DB TO btc_app;
    GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO btc_app;
    GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO btc_app;
    GRANT ALL PRIVILEGES ON SCHEMA public TO btc_app;
EOSQL

echo "Database initialization completed successfully!"