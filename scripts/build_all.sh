#!/bin/bash

echo "Building BTC Sentiment Forecast Pipeline..."

# Check if Docker is available
if ! command -v docker &> /dev/null; then
    echo "Docker is not installed or not in PATH"
    exit 1
fi

# Check if Docker daemon is running
if ! docker info &> /dev/null; then
    echo "Docker daemon is not running. Please start Docker first."
    echo "Try: sudo systemctl start docker"
    exit 1
fi

# Build all services
echo "Building btc-producer..."
docker build -t btc-producer ./docker/btc_producer/

echo "Building news-producer..."
docker build -t news-producer ./docker/news_producer/

echo "Building spark-job..."
docker build -t spark-job ./docker/spark_job/

echo "Building model-service..."
docker build -t model-service ./docker/model_service/

echo "Building dashboard..."
docker build -t dashboard ./docker/dashboard/

echo "All images built successfully!"
echo "Run 'docker compose up' to start the pipeline."