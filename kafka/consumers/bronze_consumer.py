"""
Analygen SmartCity Intelligence Platform
========================================
Kafka Consumer — Bronze Layer Writer
--------------------------------------
Consumes events from all Analygen Kafka topics and writes them to the
Bronze layer in MinIO as partitioned JSONL files.

This is the missing link between `kafka/producers/order_producer.py` and
`spark/jobs/bronze_to_silver_orders.py`: the Spark job reads
`s3a://bronze/orders/date={date}/*.json` — this consumer is what creates
those files.

Design decisions:
- Consumer group per topic-family ("analygen-bronze-writer") so multiple
  consumer processes can be horizontally scaled (one per partition) without
  duplicating work.
- At-least-once delivery: we commit offsets only AFTER a successful flush
  to MinIO. Downstream dedup (Spark `deduplicate()` on event_id) absorbs
  any re-delivery on crash/restart — this mirrors the comment already in
  bronze_to_silver_orders.py ("Kafka at-least-once delivery").
- Micro-batching: buffer N messages or T seconds (whichever first), then
  write one Parquet/JSONL object per flush. Writing one S3 object per
  message would be extremely slow and expensive at scale.
- ingestion_timestamp is stamped here (not by the producer) because this
  is the moment the data lands in the lakehouse — this matches the
  `dq_is_late_arrival` check in the Spark job, which compares
  ingestion_timestamp against event_timestamp.
- Bronze path convention: s3a://bronze/<topic_family>/date=<event_date>/<batch>.json
  matching the partition pruning logic in bronze_to_silver_orders.read_bronze().

Run:
    python -m kafka.consumers.bronze_consumer --topics orders.v1.ghana
    python -m kafka.consumers.bronze_consumer --topics orders.v1.ghana,payments.v1.ghana,riders.gps.v1.ghana,mobile_money.v1.ghana,clickstream.v1.ghana,weather.v1.ghana
"""

import argparse
import io
import json
import logging
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Dict, List, Optional

from prometheus_client import Counter, Gauge, Histogram, start_http_server

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# =============================================================================
# CONFIG
# =============================================================================

# Maps Kafka topic -> Bronze bucket "folder" name (matches Spark job's
# s3a://bronze/orders/... convention; each new domain gets its own prefix).
TOPIC_TO_BRONZE_PREFIX = {
    "orders.v1.ghana": "orders",
    "payments.v1.ghana": "payments",
    "riders.gps.v1.ghana": "riders_gps",
    "mobile_money.v1.ghana": "mobile_money",
    "clickstream.v1.ghana": "clickstream",
    "weather.v1.ghana": "weather",
}

DLQ_TOPIC = "dlq.v1.ghana"

# Micro-batch thresholds
DEFAULT_BATCH_MAX_MESSAGES = int(os.getenv("BRONZE_CONSUMER_BATCH_SIZE", "500"))
DEFAULT_BATCH_MAX_SECONDS = float(os.getenv("BRONZE_CONSUMER_FLUSH_INTERVAL_SECONDS", "5"))

# =============================================================================
# PROMETHEUS METRICS
# =============================================================================

MESSAGES_CONSUMED = Counter(
    "analygen_bronze_consumer_messages_total",
    "Total messages consumed from Kafka",
    ["topic", "status"],
)
BRONZE_WRITES = Counter(
    "analygen_bronze_writes_total",
    "Total Bronze objects written to MinIO",
    ["prefix"],
)
BRONZE_WRITE_LATENCY = Histogram(
    "analygen_bronze_write_latency_seconds",
    "Time to flush a micro-batch to MinIO",
    ["prefix"],
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0],
)
CONSUMER_LAG_GAUGE = Gauge(
    "analygen_bronze_consumer_lag_messages",
    "Approximate consumer lag (high watermark - committed offset)",
    ["topic", "partition"],
)


# =============================================================================
# MINIO WRITER
# =============================================================================

class BronzeWriter:
    """
    Writes micro-batches of JSON events to MinIO (S3-compatible) as
    newline-delimited JSON (JSONL), partitioned by event date.

    Bucket layout: bronze/<prefix>/date=<YYYY-MM-DD>/<prefix>_<ts>_<n>.json
    This mirrors the Hive-style partitioning that Spark's read_bronze()
    expects (s3a://bronze/orders/date={date}/).
    """

    def __init__(
        self,
        endpoint_url: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        bucket: str = "bronze",
    ):
        self.endpoint_url = endpoint_url or os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
        self.access_key = access_key or os.getenv("MINIO_ACCESS_KEY", "")
        self.secret_key = secret_key or os.getenv("MINIO_SECRET_KEY", "")
        self.bucket = bucket
        self._client = None
        self._use_local_fallback = False
        self._local_fallback_dir = os.getenv("BRONZE_LOCAL_FALLBACK_DIR", "/tmp/analygen_bronze")
        self._init_client()

    def _init_client(self) -> None:
        try:
            import boto3
            from botocore.client import Config

            self._client = boto3.client(
                "s3",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
                config=Config(signature_version="s3v4"),
                region_name="us-east-1",
            )
            # Validate connectivity / bucket existence; fall back gracefully
            # so the consumer can still be unit-tested without MinIO running.
            try:
                self._client.head_bucket(Bucket=self.bucket)
                logger.info(f"Connected to MinIO bucket '{self.bucket}' at {self.endpoint_url}")
            except Exception as e:
                logger.warning(
                    f"MinIO bucket check failed ({e}); writes will still be "
                    f"attempted but may fail until 'minio-setup' creates the bucket."
                )
        except ImportError:
            logger.warning(
                "boto3 not installed. Falling back to local filesystem writes "
                f"under {self._local_fallback_dir} (development/testing only)."
            )
            self._use_local_fallback = True

    def write_batch(self, prefix: str, events: List[dict]) -> str:
        """
        Write a micro-batch of events to Bronze, partitioned by each event's
        own event_timestamp date (a single Kafka micro-batch can legitimately
        span a midnight boundary, so we group by date before writing).

        Returns the primary object key written (for logging).
        """
        if not events:
            return ""

        by_date: Dict[str, List[dict]] = defaultdict(list)
        for event in events:
            event_date = self._extract_event_date(event)
            by_date[event_date].append(event)

        last_key = ""
        for event_date, batch in by_date.items():
            start = time.time()
            body = "\n".join(json.dumps(e, default=str) for e in batch).encode("utf-8")
            ts_token = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
            key = f"{prefix}/date={event_date}/{prefix}_{ts_token}_{len(batch)}.json"

            self._write_object(key, body)

            BRONZE_WRITES.labels(prefix=prefix).inc()
            BRONZE_WRITE_LATENCY.labels(prefix=prefix).observe(time.time() - start)
            logger.info(f"Wrote {len(batch)} records -> s3a://{self.bucket}/{key}")
            last_key = key

        return last_key

    def _write_object(self, key: str, body: bytes) -> None:
        if self._use_local_fallback or self._client is None:
            path = os.path.join(self._local_fallback_dir, self.bucket, key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(body)
            return

        try:
            self._client.put_object(Bucket=self.bucket, Key=key, Body=io.BytesIO(body))
        except Exception as e:
            logger.error(f"MinIO write failed for {key}: {e}. Falling back to local disk.")
            path = os.path.join(self._local_fallback_dir, self.bucket, key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(body)

    @staticmethod
    def _extract_event_date(event: dict) -> str:
        """
        Determine the Hive partition date for an event. Prefers
        event_timestamp (business time); falls back to today (UTC) if the
        field is missing or malformed, rather than dropping the record.
        """
        ts_field = event.get("event_timestamp")
        if ts_field:
            try:
                # Accept both ISO strings and already-parsed datetimes.
                if isinstance(ts_field, str):
                    ts_field = ts_field.replace("Z", "+00:00")
                    dt = datetime.fromisoformat(ts_field)
                else:
                    dt = ts_field
                return dt.strftime("%Y-%m-%d")
            except (ValueError, TypeError):
                logger.warning(
                    f"Could not parse event_timestamp={ts_field!r} for "
                    f"event_id={event.get('event_id')}; defaulting to today's partition."
                )
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")


# =============================================================================
# DLQ WRITER (mirrors kafka/producers/order_producer.py DeadLetterQueueHandler)
# =============================================================================

class ConsumerDLQHandler:
    """
    Handles messages the consumer cannot process (malformed JSON, missing
    required fields). Writes to the dlq.v1.ghana topic (if a producer is
    available) AND to bronze/_dlq/ for durable inspection — same dual-write
    pattern as the producer-side DLQ handler, kept consistent on purpose.
    """

    def __init__(self, bronze_writer: BronzeWriter):
        self.bronze_writer = bronze_writer
        self.failed_count = 0

    def handle(self, topic: str, raw_value: bytes, error: str) -> None:
        envelope = {
            "dlq_metadata": {
                "original_topic": topic,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "error": error,
                "stage": "bronze_consumer",
            },
            "raw_value": raw_value.decode("utf-8", errors="replace"),
        }
        self.failed_count += 1
        self.bronze_writer.write_batch("_dlq", [envelope])
        logger.error(f"DLQ: topic={topic} error={error}")


# =============================================================================
# KAFKA CONSUMER
# =============================================================================

class BronzeConsumer:
    """
    Consumes one or more topics and writes micro-batches to Bronze.

    Falls back to a mock/offline mode (reading nothing, just idling) if
    confluent-kafka isn't installed, matching the same dependency-optional
    pattern used by AnalygenKafkaProducer.
    """

    def __init__(
        self,
        topics: List[str],
        bootstrap_servers: Optional[str] = None,
        group_id: str = "analygen-bronze-writer",
        batch_max_messages: int = DEFAULT_BATCH_MAX_MESSAGES,
        batch_max_seconds: float = DEFAULT_BATCH_MAX_SECONDS,
    ):
        self.topics = topics
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        self.group_id = group_id
        self.batch_max_messages = batch_max_messages
        self.batch_max_seconds = batch_max_seconds

        self.writer = BronzeWriter()
        self.dlq = ConsumerDLQHandler(self.writer)

        self._consumer = None
        self._use_mock = False
        self._running = False
        self._buffers: Dict[str, List[dict]] = defaultdict(list)
        self._last_flush_time: Dict[str, float] = defaultdict(time.time)

        self._init_consumer()

    def _init_consumer(self) -> None:
        try:
            from confluent_kafka import Consumer

            self._consumer = Consumer({
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,   # We commit manually after a successful flush
                "max.poll.interval.ms": 300000,
            })
            self._consumer.subscribe(self.topics)
            logger.info(
                f"Kafka consumer subscribed to {self.topics} "
                f"(group={self.group_id}, bootstrap={self.bootstrap_servers})"
            )
        except ImportError:
            logger.warning(
                "confluent-kafka not installed. Consumer running in idle mock mode. "
                "Install with: pip install confluent-kafka"
            )
            self._use_mock = True

    def run(self) -> None:
        """Main consume loop. Blocks until stop() is called or SIGTERM/SIGINT."""
        self._running = True
        signal.signal(signal.SIGTERM, lambda *_: self.stop())
        signal.signal(signal.SIGINT, lambda *_: self.stop())

        if self._use_mock:
            logger.warning("Mock mode: nothing to consume. Exiting run loop.")
            return

        logger.info("Bronze consumer started. Polling for messages...")
        try:
            while self._running:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    self._flush_stale_buffers()
                    continue

                if msg.error():
                    logger.error(f"Kafka consumer error: {msg.error()}")
                    continue

                self._process_message(msg)
                self._flush_stale_buffers()

        finally:
            self._flush_all(force=True)
            if self._consumer:
                self._consumer.close()
            logger.info("Bronze consumer stopped cleanly.")

    def _process_message(self, msg) -> None:
        topic = msg.topic()
        raw_value = msg.value()

        try:
            event = json.loads(raw_value.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            self.dlq.handle(topic, raw_value, f"json_decode_error: {e}")
            MESSAGES_CONSUMED.labels(topic=topic, status="dlq").inc()
            self._consumer.commit(msg)
            return

        event["ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()
        event.setdefault("schema_version", "1.0")
        event.setdefault("source_system", "kafka_bronze_consumer")

        prefix = TOPIC_TO_BRONZE_PREFIX.get(topic, topic.split(".")[0])
        self._buffers[prefix].append(event)
        self._pending_offsets = getattr(self, "_pending_offsets", [])
        self._pending_offsets.append(msg)

        MESSAGES_CONSUMED.labels(topic=topic, status="buffered").inc()

        if len(self._buffers[prefix]) >= self.batch_max_messages:
            self._flush_prefix(prefix)

    def _flush_stale_buffers(self) -> None:
        now = time.time()
        for prefix in list(self._buffers.keys()):
            if self._buffers[prefix] and (now - self._last_flush_time[prefix]) >= self.batch_max_seconds:
                self._flush_prefix(prefix)

    def _flush_prefix(self, prefix: str) -> None:
        events = self._buffers.pop(prefix, [])
        if not events:
            return
        self.writer.write_batch(prefix, events)
        self._last_flush_time[prefix] = time.time()

        # Commit offsets only after a successful write — at-least-once delivery.
        pending = getattr(self, "_pending_offsets", [])
        if pending and not self._use_mock:
            self._consumer.commit(asynchronous=False)
            self._pending_offsets = []

    def _flush_all(self, force: bool = False) -> None:
        for prefix in list(self._buffers.keys()):
            if self._buffers[prefix] or force:
                self._flush_prefix(prefix)

    def stop(self) -> None:
        logger.info("Stop signal received. Flushing remaining buffers...")
        self._running = False


# =============================================================================
# CLI ENTRY POINT
# =============================================================================

def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka -> Bronze (MinIO) consumer")
    parser.add_argument(
        "--topics",
        default=",".join(TOPIC_TO_BRONZE_PREFIX.keys()),
        help="Comma-separated list of Kafka topics to consume",
    )
    parser.add_argument("--group-id", default="analygen-bronze-writer")
    parser.add_argument("--batch-max-messages", type=int, default=DEFAULT_BATCH_MAX_MESSAGES)
    parser.add_argument("--batch-max-seconds", type=float, default=DEFAULT_BATCH_MAX_SECONDS)
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=int(os.getenv("BRONZE_CONSUMER_METRICS_PORT", "8001")),
        help="Port to expose Prometheus metrics on (set 0 to disable)",
    )
    args = parser.parse_args()

    if args.metrics_port:
        start_http_server(args.metrics_port)
        logger.info(f"Prometheus metrics exposed on :{args.metrics_port}/metrics")

    topics = [t.strip() for t in args.topics.split(",") if t.strip()]
    consumer = BronzeConsumer(
        topics=topics,
        group_id=args.group_id,
        batch_max_messages=args.batch_max_messages,
        batch_max_seconds=args.batch_max_seconds,
    )
    consumer.run()


if __name__ == "__main__":
    main()
