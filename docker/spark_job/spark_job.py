import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BTCSparkJob:
    def __init__(self):
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        self.spark = SparkSession.builder \
            .appName("BTC-Sentiment-Pipeline") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        
    def create_price_stream(self):
        price_schema = StructType([
            StructField("date", StringType(), True),  # Changed from timestamp to date
            StructField("open", DoubleType(), True),
            StructField("high", DoubleType(), True),
            StructField("low", DoubleType(), True),
            StructField("close", DoubleType(), True),
            StructField("volume", DoubleType(), True),
            StructField("market_cap", DoubleType(), True),  # Added market cap for daily data
            StructField("produced_at", StringType(), True)
        ])
        
        price_stream = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", "btc_price") \
            .option("startingOffsets", "latest") \
            .load()
            
        price_parsed = price_stream.select(
            from_json(col("value").cast("string"), price_schema).alias("data"),
            col("timestamp").alias("kafka_timestamp")
        ).select("data.*", "kafka_timestamp")
        
        return price_parsed
    
    def create_news_stream(self):
        news_schema = StructType([
            StructField("title", StringType(), True),
            StructField("url", StringType(), True),
            StructField("time_published", StringType(), True),
            StructField("summary", StringType(), True),
            StructField("overall_sentiment_score", DoubleType(), True),
            StructField("overall_sentiment_label", StringType(), True),
            StructField("btc_sentiment_score", DoubleType(), True),
            StructField("btc_sentiment_label", StringType(), True),
            StructField("produced_at", StringType(), True)
        ])
        
        news_stream = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", "btc_news") \
            .option("startingOffsets", "latest") \
            .load()
            
        news_parsed = news_stream.select(
            from_json(col("value").cast("string"), news_schema).alias("data"),
            col("timestamp").alias("kafka_timestamp")
        ).select("data.*", "kafka_timestamp")
        
        return news_parsed
    
    def add_technical_indicators(self, df):
        # For streaming data, calculate simple daily indicators without complex windowing
        df_with_indicators = df.withColumn(
            "daily_change", col("close") - col("open")
        ).withColumn(
            "daily_return", (col("close") - col("open")) / col("open")
        ).withColumn(
            "daily_volatility", (col("high") - col("low")) / col("open")
        ).withColumn(
            "sma_20", col("close")  # Placeholder - will be calculated in model service
        ).withColumn(
            "sma_50", col("close")  # Placeholder - will be calculated in model service
        ).withColumn(
            "price_change", lit(0.0)  # Placeholder - will be calculated in model service
        )
        
        return df_with_indicators
    
    def aggregate_sentiment(self, news_df):
        # Aggregate sentiment over daily windows
        sentiment_agg = news_df \
            .withWatermark("kafka_timestamp", "1 day") \
            .groupBy(
                window(col("kafka_timestamp"), "1 day")
            ).agg(
                avg("overall_sentiment_score").alias("avg_sentiment_score"),
                avg("btc_sentiment_score").alias("avg_btc_sentiment_score"),
                count("*").alias("news_count")
            ).select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                "avg_sentiment_score",
                "avg_btc_sentiment_score",
                "news_count"
            )
        
        return sentiment_agg
    
    def join_price_sentiment(self, price_df, sentiment_df):
        # Convert date to timestamp for joining with daily sentiment windows
        price_windowed = price_df.withColumn(
            "price_date_ts", 
            to_timestamp(col("date"), "yyyy-MM-dd")
        ).withColumn(
            "price_window_start",
            date_trunc("day", col("price_date_ts"))
        )
        
        # Join price and sentiment data on daily boundaries
        joined = price_windowed.alias("p").join(
            sentiment_df.alias("s"),
            col("p.price_window_start") == col("s.window_start"),
            "left"
        ).select(
            "p.*",
            coalesce("s.avg_sentiment_score", lit(0.0)).alias("sentiment_score"),
            coalesce("s.avg_btc_sentiment_score", lit(0.0)).alias("btc_sentiment_score"),
            coalesce("s.news_count", lit(0)).alias("news_count")
        )
        
        return joined
    
    def write_to_kafka(self, df, topic):
        def process_batch(batch_df, batch_id):
            if batch_df.count() > 0:
                kafka_df = batch_df.select(
                    to_json(struct("*")).alias("value")
                ).select("value")
                
                kafka_df.write \
                    .format("kafka") \
                    .option("kafka.bootstrap.servers", self.kafka_servers) \
                    .option("topic", topic) \
                    .save()
                
                logger.info(f"Batch {batch_id}: Sent {kafka_df.count()} records to {topic}")
        
        return df.writeStream \
            .foreachBatch(process_batch) \
            .outputMode("append") \
            .trigger(processingTime="5 minutes")  # Less frequent for daily data
    
    def run(self):
        logger.info("Starting Spark Streaming Job...")
        
        # Create price stream
        price_stream = self.create_price_stream()
        
        # Add technical indicators to price stream
        price_with_indicators = self.add_technical_indicators(price_stream)
        
        # Add default sentiment values since news stream might be empty
        enriched_data = price_with_indicators.withColumn(
            "sentiment_score", lit(0.0)
        ).withColumn(
            "btc_sentiment_score", lit(0.0)
        ).withColumn(
            "news_count", lit(0)
        )
        
        # Write enriched data to features topic
        features_query = self.write_to_kafka(enriched_data, "btc_features") \
            .start()
        
        # Also write individual price updates
        price_query = self.write_to_kafka(price_with_indicators, "btc_price_enriched") \
            .start()
        
        try:
            features_query.awaitTermination()
            price_query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("Stopping Spark job...")
            features_query.stop()
            price_query.stop()

if __name__ == "__main__":
    job = BTCSparkJob()
    job.run()