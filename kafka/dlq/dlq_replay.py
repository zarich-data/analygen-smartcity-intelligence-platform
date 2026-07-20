"""
Analygen SmartCity Intelligence Platform
========================================
Dead Letter Queue — Inspection & Replay
-------------------------------------------
kafka/producers/order_producer.py's DeadLetterQueueHandler writes every
unrecoverable send failure to a local JSONL file (`/tmp/analygen_dlq.jsonl`
by default) with a diagnostic envelope: original topic, error, attempt
count, timestamp, and the original payload.

This module is the operator-facing half of that loop:
  - `inspect`  : summarize what's in the DLQ (counts by topic/error)
  - `replay`   : re-attempt sending DLQ'd messages back to their original topic
  - `purge`    : clear the DLQ file after a successful replay or triage

In a production deployment, the DLQ would be a Kafka topic itself
(`dlq.v1.ghana`, already named as a constant in order_producer.py) consumed
by an alerting service; the local JSONL file is the development-mode
equivalent so this works without a running cluster.

Run:
    python -m kafka.dlq.dlq_replay inspect
    python -m kafka.dlq.dlq_replay replay --topic orders.v1.ghana
    python -m kafka.dlq.dlq_replay purge --confirm
"""

import argparse
import json
import logging
import os
import shutil
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Optional

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("analygen.dlq")

DEFAULT_DLQ_PATH = "/tmp/analygen_dlq.jsonl"


def _read_dlq(path: str) -> list:
    p = Path(path)
    if not p.exists():
        return []
    records = []
    with open(p) as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as e:
                logger.warning(f"Skipping malformed DLQ line {line_no}: {e}")
    return records


def inspect_dlq(path: str = DEFAULT_DLQ_PATH) -> dict:
    records = _read_dlq(path)
    if not records:
        print(f"DLQ is empty ({path} not found or has 0 valid records).")
        return {"total": 0}

    by_topic = Counter()
    by_error_prefix = Counter()
    oldest, newest = None, None

    for r in records:
        meta = r.get("dlq_metadata", {})
        topic = meta.get("original_topic", "unknown")
        error = meta.get("error", "unknown")[:60]
        by_topic[topic] += 1
        by_error_prefix[error.split(":")[0]] += 1
        ts = meta.get("failed_at")
        if ts:
            if oldest is None or ts < oldest:
                oldest = ts
            if newest is None or ts > newest:
                newest = ts

    print(f"\nDLQ Report — {path}")
    print(f"{'=' * 50}")
    print(f"Total dead-lettered messages: {len(records)}")
    print(f"Oldest failure: {oldest}")
    print(f"Newest failure: {newest}\n")
    print("By topic:")
    for topic, count in by_topic.most_common():
        print(f"  {topic:30s} {count:>6,}")
    print("\nBy error category:")
    for error, count in by_error_prefix.most_common():
        print(f"  {error:30s} {count:>6,}")

    return {
        "total": len(records),
        "by_topic": dict(by_topic),
        "by_error": dict(by_error_prefix),
        "oldest": oldest,
        "newest": newest,
    }


def replay_dlq(
    path: str = DEFAULT_DLQ_PATH,
    topic_filter: Optional[str] = None,
    bootstrap_servers: str = "localhost:9092",
    dry_run: bool = False,
) -> dict:
    """
    Re-attempt sending every DLQ'd message (optionally filtered to one topic)
    back to its original topic. Successfully replayed messages are written
    to a `.replayed` sidecar file rather than deleted, so the original DLQ
    file stays a complete audit trail until explicitly purged.
    """
    from kafka.producers.order_producer import AnalygenKafkaProducer

    records = _read_dlq(path)
    if topic_filter:
        records = [r for r in records if r.get("dlq_metadata", {}).get("original_topic") == topic_filter]

    if not records:
        print("Nothing to replay.")
        return {"replayed": 0, "failed": 0}

    if dry_run:
        print(f"[DRY RUN] Would replay {len(records)} message(s)")
        return {"replayed": 0, "failed": 0, "would_replay": len(records)}

    producer = AnalygenKafkaProducer(bootstrap_servers=bootstrap_servers)
    replayed, failed = 0, 0
    replayed_log = Path(path).with_suffix(".replayed.jsonl")

    with open(replayed_log, "a") as out:
        for r in records:
            topic = r.get("dlq_metadata", {}).get("original_topic")
            payload = r.get("original_payload", {})
            if not topic or not payload:
                failed += 1
                continue
            # Skip schema validation on replay — the message already failed
            # once; we want to know if it succeeds against Kafka itself now,
            # not re-fail it on the same validation rule.
            success = producer.send_event(topic, payload, validate_schema=False)
            if success:
                replayed += 1
                out.write(json.dumps({
                    "replayed_at": datetime.utcnow().isoformat(),
                    "topic": topic,
                    "event_id": payload.get("event_id"),
                }) + "\n")
            else:
                failed += 1

    producer.flush()
    logger.info(f"Replay complete: {replayed} succeeded, {failed} failed")
    return {"replayed": replayed, "failed": failed}


def purge_dlq(path: str = DEFAULT_DLQ_PATH, confirm: bool = False, backup: bool = True) -> None:
    if not confirm:
        print("Refusing to purge without --confirm. Run with --confirm to proceed.")
        return
    p = Path(path)
    if not p.exists():
        print("DLQ file does not exist already — nothing to purge.")
        return
    if backup:
        backup_path = p.with_suffix(f".bak.{int(datetime.utcnow().timestamp())}.jsonl")
        shutil.copy(p, backup_path)
        print(f"Backed up to {backup_path}")
    p.unlink()
    print(f"Purged {path}")


def main():
    parser = argparse.ArgumentParser(description="Analygen DLQ inspection/replay tool")
    parser.add_argument("--path", default=DEFAULT_DLQ_PATH, help="Path to DLQ JSONL file")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("inspect")

    replay_p = subparsers.add_parser("replay")
    replay_p.add_argument("--topic", default=None, help="Only replay this topic")
    replay_p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    replay_p.add_argument("--dry-run", action="store_true")

    purge_p = subparsers.add_parser("purge")
    purge_p.add_argument("--confirm", action="store_true")
    purge_p.add_argument("--no-backup", action="store_true")

    args = parser.parse_args()

    if args.command == "inspect":
        inspect_dlq(args.path)
    elif args.command == "replay":
        replay_dlq(args.path, topic_filter=args.topic, bootstrap_servers=args.bootstrap_servers, dry_run=args.dry_run)
    elif args.command == "purge":
        purge_dlq(args.path, confirm=args.confirm, backup=not args.no_backup)


if __name__ == "__main__":
    main()
