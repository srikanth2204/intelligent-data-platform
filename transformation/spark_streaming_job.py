#!/usr/bin/env python3
"""
Production-grade PySpark Structured Streaming Application with Delta Lake target.
Implements schema enforcement, data quality routing (DLQ), watermarking,
deduplication, and RocksDB state storage optimization.
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, current_timestamp, struct, to_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType
)

def create_spark_session() -> SparkSession:
    """Builds an optimized Spark Session with Delta Lake and Kryo configuration."""
    builder = SparkSession.builder \
        .appName("IntelligentDataPlatform-StreamingProcessor") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.enabled", "true") \
        # Use RocksDB as the state store provider for watermarks to handle larger state scale
        .config("spark.sql.streaming.stateStore.providerClass", 
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider") \
        .config("spark.sql.streaming.schemaInference", "false") \
        # Low partition count for local docker execution to prevent executor thrashing
        .config("spark.sql.shuffle.partitions", "2") \
        # Spark-Delta Lake dependencies
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    return builder.getOrCreate()

# strict transaction payload schema definition
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("timestamp", StringType(), False),
    StructField("location", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("card_present", BooleanType(), True),
    StructField("is_anomaly_ground_truth", BooleanType(), True)
])

def main() -> None:
    # Environment Variables configuration
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "fintech.transactions.raw")
    delta_target_path = os.getenv("DELTA_TARGET_PATH", "/opt/spark/data/bronze_transactions")
    dlq_target_path = os.getenv("DLQ_TARGET_PATH", "/opt/spark/data/dlq_transactions")
    checkpoint_dir = os.getenv("CHECKPOINT_DIR", "/opt/spark/data/checkpoints/streaming_processor")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("INFO")

    print(f"Starting Spark Structured Streaming Job subscribing to: {kafka_topic}")

    # 1. Read Stream from Kafka Broker
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    # 2. Raw JSON parsing and validation
    parsed_stream = kafka_stream \
        .selectExpr("CAST(key AS STRING) as kafka_key", "CAST(value AS STRING) as payload") \
        .select(
            col("kafka_key"),
            from_json(col("payload"), TRANSACTION_SCHEMA).alias("data"),
            col("payload").alias("raw_payload")
        )

    # Enforce data parsing safety. If fields are missing/corrupted, data is null.
    # Check schema completeness (e.g. key attributes cannot be null)
    invalid_rows_expr = (
        col("data.transaction_id").isNull() |
        col("data.user_id").isNull() |
        col("data.amount").isNull() |
        col("data.timestamp").isNull()
    )

    # 3. Stream routing to DLQ for malformed payloads
    dlq_stream = parsed_stream \
        .filter(invalid_rows_expr) \
        .select(
            col("kafka_key").alias("key"),
            col("raw_payload").alias("corrupted_payload"),
            current_timestamp().alias("ingested_at"),
            col("data.timestamp").alias("original_timestamp")
        )

    # 4. Stream routing to Target Bronze Delta Lake Table
    valid_stream = parsed_stream \
        .filter(~invalid_rows_expr) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("timestamp"))) \
        .withColumn("ingested_at", current_timestamp())

    # 5. Apply Watermarking & Deduplication
    # Deduplicate on transaction_id + event_timestamp within a 10-minute watermark
    deduplicated_stream = valid_stream \
        .withWatermark("event_timestamp", "10 minutes") \
        .dropDuplicates(["transaction_id", "event_timestamp"])

    # 6. Set Up Parallel Streaming Queries
    # Valid records query targeting Bronze Delta Lake
    valid_query = deduplicated_stream.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", f"{checkpoint_dir}/valid") \
        .option("mergeSchema", "true") \
        .trigger(processingTime="10 seconds") \
        .start(delta_target_path)

    # DLQ records query targeting dedicated folder
    dlq_query = dlq_stream.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", f"{checkpoint_dir}/dlq") \
        .option("mergeSchema", "true") \
        .trigger(processingTime="30 seconds") \
        .start(dlq_target_path)

    # Keep both streaming queries running
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
