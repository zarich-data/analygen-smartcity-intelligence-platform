"""
Analygen SmartCity Intelligence Platform
========================================
Data Generator — CLI Entrypoint
---------------------------------
Generates synthetic event data for all domains.

Usage:
  # Historical batch (3 years, full scale)
  python main.py --mode historical --days 1095 --customers 1000000

  # Quick demo (30 days, small scale)
  python main.py --mode historical --days 30 --customers 10000 --merchants 1000

  # Real-time streaming (continuous)
  python main.py --mode streaming --events-per-second 100

  # Single day backfill
  python main.py --mode backfill --date 2024-01-15 --customers 100000
"""

import argparse
import logging
import sys
import os
from datetime import datetime, timedelta

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("analygen.generator")


def run_historical(args):
    """Generate historical batch data and write directly to MinIO Bronze layer."""
    from data_generator.events.order_generator import OrderEventGenerator
    import json
    import boto3
    from botocore.client import Config

    logger.info(f"Starting historical generation: {args.days} days, "
                f"{args.customers:,} customers, {args.merchants:,} merchants")

    # Initialize generators
    gen = OrderEventGenerator(seed=42)
    gen.initialize(
        n_customers=args.customers,
        n_merchants=args.merchants,
        n_riders=args.riders,
    )

    # MinIO client
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "analygen_admin"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "analygen_secret_2024"),
        config=Config(signature_version="s3v4"),
    )

    end_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    start_date = end_date - timedelta(days=args.days)

    total_written = 0
    buffer = []
    BUFFER_SIZE = 10_000

    logger.info(f"Generating events from {start_date.date()} to {end_date.date()}")

    for event in gen.generate_batch(
        start_date=start_date,
        end_date=end_date,
        events_per_day=args.events_per_day,
    ):
        buffer.append(event.dict())

        if len(buffer) >= BUFFER_SIZE:
            _flush_to_minio(s3, buffer, "orders")
            total_written += len(buffer)
            buffer = []

            if total_written % 100_000 == 0:
                rate = total_written / max(1, (datetime.utcnow() - end_date).total_seconds() + args.days * 86400)
                logger.info(f"Progress: {total_written:,} events written")

    # Flush remaining
    if buffer:
        _flush_to_minio(s3, buffer, "orders")
        total_written += len(buffer)

    logger.info(f"Historical generation complete: {total_written:,} order events written to Bronze")


def run_streaming(args):
    """Run continuous streaming producer."""
    from kafka.producers.order_producer import StreamingOrderProducer

    logger.info(f"Starting streaming producer at {args.events_per_second} events/sec")

    producer = StreamingOrderProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        events_per_second=args.events_per_second,
    )
    producer.start(duration_seconds=args.duration)


def _flush_to_minio(s3_client, events: list, domain: str) -> None:
    """Write a batch of events to MinIO Bronze layer as JSONL."""
    import json
    from datetime import datetime

    if not events:
        return

    # Group by date and region for partitioning
    by_partition = {}
    for event in events:
        date = str(event.get("event_timestamp", ""))[:10]
        region = event.get("region_code", "GHA-UNKNOWN")
        key = (date, region)
        if key not in by_partition:
            by_partition[key] = []
        by_partition[key].append(event)

    for (date, region), partition_events in by_partition.items():
        s3_key = (
            f"{domain}/date={date}/region_code={region}/"
            f"batch_{datetime.utcnow().strftime('%H%M%S%f')}.jsonl"
        )
        content = "\n".join(json.dumps(e, default=str) for e in partition_events)
        try:
            s3_client.put_object(
                Bucket="bronze",
                Key=s3_key,
                Body=content.encode("utf-8"),
            )
        except Exception as e:
            logger.error(f"Failed to write to MinIO: {e}")


def main():
    parser = argparse.ArgumentParser(
        description="Analygen SmartCity Data Generator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )

    subparsers = parser.add_subparsers(dest="mode")

    # Historical mode
    hist = subparsers.add_parser("historical", help="Generate historical batch data")
    hist.add_argument("--days", type=int, default=365, help="Days of history to generate")
    hist.add_argument("--customers", type=int, default=100_000, help="Customer pool size")
    hist.add_argument("--merchants", type=int, default=5_000, help="Merchant pool size")
    hist.add_argument("--riders", type=int, default=2_000, help="Rider pool size")
    hist.add_argument("--events-per-day", type=int, default=10_000, help="Target events per day")

    # Streaming mode
    stream = subparsers.add_parser("streaming", help="Continuous real-time streaming")
    stream.add_argument("--events-per-second", type=int, default=50)
    stream.add_argument("--duration", type=int, default=None, help="Duration in seconds (None=forever)")
    stream.add_argument("--customers", type=int, default=10_000)
    stream.add_argument("--merchants", type=int, default=1_000)
    stream.add_argument("--riders", type=int, default=500)

    # Also support flat args (backward compat)
    parser.add_argument("--mode", choices=["historical", "streaming", "backfill"],
                        help="Generation mode")
    parser.add_argument("--days", type=int, default=365)
    parser.add_argument("--customers", type=int, default=100_000)
    parser.add_argument("--merchants", type=int, default=5_000)
    parser.add_argument("--riders", type=int, default=2_000)
    parser.add_argument("--events-per-day", type=int, default=10_000)
    parser.add_argument("--events-per-second", type=int, default=50)
    parser.add_argument("--duration", type=int, default=None)

    args = parser.parse_args()

    if not args.mode:
        parser.print_help()
        sys.exit(1)

    if args.mode == "historical":
        run_historical(args)
    elif args.mode == "streaming":
        run_streaming(args)
    else:
        logger.error(f"Unknown mode: {args.mode}")
        sys.exit(1)


if __name__ == "__main__":
    main()
