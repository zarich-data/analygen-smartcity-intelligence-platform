"""
Analygen SmartCity Intelligence Platform
========================================
Spark Structured Streaming: Kafka -> Bronze (Delta)
-------------------------------------------------------
The README promises "batch + structured streaming." Today the only path
from Kafka into Bronze is kafka/consumers/bronze_consumer.py (a lightweight
confluent-kafka consumer that micro-batches JSONL into MinIO — good enough
for moderate-volume topics like orders/payments). This job is the Spark-native
structured-streaming alternative, intended for the highest-volume topic in
the platform — `riders.gps.v1.ghana` (a GPS ping every ~30s per active rider,
which at scale dwarfs every other topic combined).

Why a separate engine for this one topic instead of just scaling the Python
consumer?
- Spark Structured Streaming gives us native watermarking + dedup at scale,
  exactly-once Delta sink semantics, and the same DataFrame API the batch
  Bronze->Silver job already uses — one mental model for both.
- The Python bronze_consumer.py remains the simpler, lower-latency path for
  every other topic; this is additive, not a replacement.

Design decisions:
1. Watermarking (10 minutes): GPS pings can arrive slightly out of order
   under mobile network jitter. The watermark bounds how long we wait for
   late data before finalizing a window, without unbounded state growth.
2. Exactly-once via Delta + checkpointing: checkpointLocation + Delta's
   transaction log gives us idempotent reprocessing on job restart.
3. trigger(processingTime=...): micro-batch trigger, not continuous mode —
   continuous processing mode in Spark is still experimental and drops
   several operators we rely on (dedup, watermark aggregations).
4. Partitioning by event_date + city: matches the partition pruning pattern
   already used in bronze_to_silver_orders.py, so downstream Silver jobs
   reading Bronze via either path see consistent partition layout.

Run (from docker, spark-submit container):
  spark-submit \\
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\\
io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4 \\
    spark/streaming/bronze_streaming_job.py --topic riders.gps.v1.ghana
"""

import argparse
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    DoubleType, IntegerType,
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# Topic -> (bronze prefix, Spark schema for the JSON payload). Schema must
# match data_generator/core/schemas.py field-for-field; this is the Spark-side
# half of the same data contract enforced by kafka/schemas/schema_registry.py.
TOPIC_CONFIG = {
    "riders.gps.v1.ghana": {
        "bronze_prefix": "riders_gps",
        "schema": StructType([
            StructField("event_id", StringType()),
            StructField("event_type", StringType()),
            StructField("event_timestamp", TimestampType()),
            StructField("schema_version", StringType()),
            StructField("source_system", StringType()),
            StructField("rider_id", StringType()),
            StructField("order_id", StringType()),
            StructField("location", StructType([
                StructField("latitude", DoubleType()),
                StructField("longitude", DoubleType()),
                StructField("accuracy_meters", DoubleType()),
                StructField("city", StringType()),
                StructField("region_code", StringType()),
            ])),
            StructField("speed_kmh", DoubleType()),
            StructField("heading_degrees", DoubleType()),
            StructField("rider_status", StringType()),
            StructField("battery_pct", IntegerType()),
            StructField("city", StringType()),
        ]),
    },
}


def create_spark_session(app_name: str = "AnalygenBronzeStreaming") -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "analygen_admin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY", "analygen_secret_2024"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", "8")  # streaming micro-batches are small; keep partitions low
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def build_streaming_query(spark: SparkSession, topic: str, trigger_seconds: int = 30):
    cfg = TOPIC_CONFIG[topic]
    bronze_prefix = cfg["bronze_prefix"]
    schema = cfg["schema"]

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    checkpoint_path = f"s3a://bronze-checkpoints/{bronze_prefix}/"
    output_path = f"s3a://bronze/{bronze_prefix}/"

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 50_000)  # backpressure: cap rows read per micro-batch
        .option("failOnDataLoss", "false")  # don't crash the job on a Kafka log-compaction/retention gap
        .load()
    )

    parsed = (
        raw
        .select(F.col("value").cast("string").alias("json_value"), F.col("timestamp").alias("kafka_timestamp"))
        .withColumn("data", F.from_json(F.col("json_value"), schema))
        .select("data.*", "kafka_timestamp")
        # ingestion_timestamp stamped here, same convention as bronze_consumer.py:
        # the moment data lands in the lakehouse, used by Silver's late-arrival check.
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_timestamp"))
    )

    # Watermark + dedup on event_id: bounds state size while still catching
    # the at-least-once redelivery Kafka can produce on consumer restart.
    deduped = (
        parsed
        .withWatermark("event_timestamp", "10 minutes")
        .dropDuplicates(["event_id"])
    )

    query = (
        deduped.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("event_date", "city")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start(output_path)
    )
    return query


def main():
    parser = argparse.ArgumentParser(description="Analygen Bronze Structured Streaming job")
    parser.add_argument("--topic", default="riders.gps.v1.ghana", choices=list(TOPIC_CONFIG.keys()))
    parser.add_argument("--trigger-seconds", type=int, default=30)
    parser.add_argument("--await-termination-seconds", type=int, default=None,
                         help="For test/CI runs: stop after N seconds instead of running forever")
    args = parser.parse_args()

    spark = create_spark_session()
    logger.info(f"Starting structured streaming job for topic={args.topic}")
    query = build_streaming_query(spark, args.topic, args.trigger_seconds)

    if args.await_termination_seconds:
        query.awaitTermination(args.await_termination_seconds)
        query.stop()
        logger.info("Streaming query stopped (test/CI mode)")
    else:
        query.awaitTermination()


if __name__ == "__main__":
    main()
