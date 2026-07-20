"""
Analygen SmartCity Intelligence Platform
========================================
Dimension Publisher — Customers & Merchants
---------------------------------------------
Publishes the generator's customer/merchant entity pools directly to the
Bronze layer as a full-snapshot batch load.

This is deliberately NOT a Kafka stream: customer/merchant profile
attributes (segment, category, registration date) change slowly, so a
periodic full-snapshot reference-data load is the appropriate pattern here
(mirrors how a real platform would batch-load a CDC snapshot from a
customer/merchant service database), as opposed to the high-frequency
event streams (orders, payments, GPS) which genuinely need Kafka.

Run once before your first `dbt run` (or any time you want to refresh the
dimension snapshot):

    python -m data_generator.publish_dimensions --customers 10000 --merchants 2000
"""

import argparse
import json
import logging
import os
from datetime import datetime, timezone

import boto3
from botocore.client import Config

from data_generator.events.order_generator import (
    generate_customer_pool,
    generate_merchant_pool,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("analygen.publish_dimensions")


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "analygen"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "zona12345"),
        config=Config(signature_version="s3v4"),
    )


def _publish(s3, records: list, prefix: str) -> None:
    """Write one NDJSON snapshot file to bronze/<prefix>/date=<today>/."""
    if not records:
        logger.warning(f"No {prefix} records generated, skipping publish")
        return

    now = datetime.now(timezone.utc)
    ingestion_ts = now.isoformat()
    date = now.strftime("%Y-%m-%d")

    for r in records:
        r["ingestion_timestamp"] = ingestion_ts

    body = "\n".join(json.dumps(r, default=str) for r in records).encode("utf-8")
    key = f"{prefix}/date={date}/{prefix}_snapshot_{now.strftime('%H%M%S')}.json"

    s3.put_object(Bucket="bronze", Key=key, Body=body)
    logger.info(f"Published {len(records):,} {prefix} records -> s3://bronze/{key}")


def main():
    parser = argparse.ArgumentParser(description="Publish customer/merchant dimension snapshots to Bronze")
    parser.add_argument("--customers", type=int, default=10_000, help="Number of customer records")
    parser.add_argument("--merchants", type=int, default=2_000, help="Number of merchant records")
    args = parser.parse_args()

    logger.info(f"Generating {args.customers:,} customers, {args.merchants:,} merchants...")
    customers = generate_customer_pool(args.customers)
    merchants = generate_merchant_pool(args.merchants)

    s3 = _s3_client()
    _publish(s3, customers, "customers")
    _publish(s3, merchants, "merchants")

    logger.info("Dimension publish complete.")


if __name__ == "__main__":
    main()