#!/bin/bash

echo "Starting BTC Sentiment Forecast Pipeline locally..."

# Check if conda environment exists
if ! conda env list | grep -q rt-btc; then
    echo "Creating conda environment from environment.yml..."
    conda env create -f environment.yml
fi

echo "Activating rt-btc environment..."
source $(conda info --base)/etc/profile.d/conda.sh
conda activate rt-btc

# Install additional requirements for local development
pip install kafka-python==2.0.2 python-multipart==0.0.6

echo "Environment setup complete!"
echo ""
echo "To run services locally:"
echo "1. Start Kafka: docker compose up zookeeper kafka -d"
echo "2. Start producers: python docker/btc_producer/btc_producer.py &"
echo "3. Start Spark job: spark-submit docker/spark_job/spark_job.py &"
echo "4. Start model service: uvicorn docker.model_service.service:app --reload"
echo "5. Start dashboard: streamlit run docker/dashboard/dashboard.py"