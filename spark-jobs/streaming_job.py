import os
import json
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.streaming import Trigger

def create_spark_session(app_name: str = "StreamingAnalytics") -> SparkSession:
    """Create and configure Spark session with Iceberg support"""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.aws.glue.GlueCatalog") \
        .config("spark.sql.catalog.iceberg.warehouse", os.getenv("ICEBERG_WAREHOUSE", "s3://streaming-data-lake/iceberg")) \
        .config("spark.sql.catalog.iceberg.s3.endpoint", os.getenv("S3_ENDPOINT", "")) \
        .config("spark.sql.catalog.iceberg.s3.access-key", os.getenv("S3_ACCESS_KEY", "")) \
        .config("spark.sql.catalog.iceberg.s3.secret-key", os.getenv("S3_SECRET_KEY", "")) \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .config("spark.sql.streaming.metricsReporter", "prometheus") \
        .config("spark.sql.streaming.metrics.prometheus.port", "9090") \
        .getOrCreate()
    
    return spark

def create_transaction_schema() -> StructType:
    """Define schema for transaction events"""
    return StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("location", StructType([
            StructField("latitude", DoubleType(), True),
            StructField("longitude", DoubleType(), True)
        ]), True),
        StructField("timestamp", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("fraud_score", DoubleType(), True)
    ])

def process_streaming_data(spark: SparkSession, kafka_bootstrap_servers: str, topic: str):
    """Process streaming data from Kafka and write to Iceberg"""
    
    # Read from Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON data
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), create_transaction_schema()).alias("data")
    ).select("data.*")
    
    # Add event timestamp
    parsed_df = parsed_df.withColumn(
        "event_timestamp", 
        to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )
    
    # Add processing timestamp
    parsed_df = parsed_df.withColumn("processing_time", current_timestamp())
    
    # Perform 1-minute tumbling window aggregations by user_id
    windowed_agg = parsed_df \
        .withWatermark("event_timestamp", "2 minutes") \
        .groupBy(
            window("event_timestamp", "1 minute"),
            col("user_id")
        ) \
        .agg(
            count("*").alias("transaction_count"),
            sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            min("amount").alias("min_amount"),
            max("amount").alias("max_amount"),
            countDistinct("merchant_id").alias("unique_merchants"),
            countDistinct("category").alias("unique_categories"),
            avg("fraud_score").alias("avg_fraud_score"),
            max("fraud_score").alias("max_fraud_score"),
            collect_list("transaction_id").alias("transaction_ids"),
            collect_list("merchant_id").alias("merchants"),
            collect_list("category").alias("categories"),
            max("processing_time").alias("processing_time")
        )
    
    # Write to Iceberg table
    query = windowed_agg.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .trigger(Trigger.ProcessingTime("30 seconds")) \
        .option("checkpointLocation", "/tmp/checkpoint/user_aggregations") \
        .option("merge-schema", "true") \
        .toTable("iceberg.analytics.user_transaction_aggregations")
    
    return query

def create_iceberg_table(spark: SparkSession):
    """Create Iceberg table if it doesn't exist"""
    spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.analytics")
    
    table_schema = """
    CREATE TABLE IF NOT EXISTS iceberg.analytics.user_transaction_aggregations (
        window_start TIMESTAMP,
        window_end TIMESTAMP,
        user_id STRING,
        transaction_count BIGINT,
        total_amount DOUBLE,
        avg_amount DOUBLE,
        min_amount DOUBLE,
        max_amount DOUBLE,
        unique_merchants BIGINT,
        unique_categories BIGINT,
        avg_fraud_score DOUBLE,
        max_fraud_score DOUBLE,
        transaction_ids ARRAY<STRING>,
        merchants ARRAY<STRING>,
        categories ARRAY<STRING>,
        processing_time TIMESTAMP
    )
    PARTITIONED BY (days(window_start))
    TBLPROPERTIES (
        'write.format.default' = 'parquet',
        'write.parquet.compression' = 'snappy'
    )
    """
    
    spark.sql(table_schema)

def main():
    """Main function to run the streaming job"""
    
    # Get configuration from environment
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "transactions")
    
    # Create Spark session
    spark = create_spark_session()
    
    # Create Iceberg table
    create_iceberg_table(spark)
    
    # Start streaming query
    query = process_streaming_data(spark, kafka_bootstrap_servers, topic)
    
    # Wait for termination
    query.awaitTermination()

if __name__ == "__main__":
    main()
