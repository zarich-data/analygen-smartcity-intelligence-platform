"""
Analygen SmartCity Intelligence Platform
========================================
Kafka Producer — Multi-Topic (Payments, Rider GPS, MoMo, Clickstream, Weather)
---------------------------------------------------------------------------------
order_producer.py covers `orders.v1.ghana`. This module covers the other 5
topics promised in the README using the same AnalygenKafkaProducer reliability
guarantees (idempotence, retries, DLQ, schema validation, Prometheus metrics).

Two modes, mirroring data_generator/main.py:
  historical  - backfill N days directly to Kafka (then bronze_consumer lands it)
  streaming   - continuous real-time simulation at a configurable combined rate

Run:
    python -m kafka.producers.multi_topic_producer streaming \\
        --topics payments,riders_gps,mobile_money,clickstream,weather \\
        --events-per-second 80

    python -m kafka.producers.multi_topic_producer historical \\
        --topics payments,riders_gps,mobile_money,clickstream,weather \\
        --days 30 --events-per-day 15000
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta
from typing import Optional

from kafka.producers.order_producer import AnalygenKafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("analygen.multi_topic_producer")

# Maps short CLI domain name -> (kafka topic, partition-key field)
DOMAIN_TOPIC_MAP = {
    "payments": ("payments.v1.ghana", "payment_id"),
    "riders_gps": ("riders.gps.v1.ghana", "rider_id"),
    "mobile_money": ("mobile_money.v1.ghana", "transaction_id"),
    "clickstream": ("clickstream.v1.ghana", "session_id"),
    "weather": ("weather.v1.ghana", "city"),
}

ALL_DOMAINS = list(DOMAIN_TOPIC_MAP.keys())


class StreamingMultiTopicProducer:
    """
    Continuously streams events across one or more of the 5 non-order topics
    at a combined target rate, split proportionally across the selected domains.
    """

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        domains: Optional[list] = None,
        events_per_second: int = 50,
        n_customers: int = 10_000,
        n_merchants: int = 1_000,
        n_riders: int = 500,
    ):
        from data_generator.events.multi_domain_generator import MultiDomainEventGenerator

        self.producer = AnalygenKafkaProducer(bootstrap_servers)
        self.domains = domains or ALL_DOMAINS
        self.events_per_second = events_per_second
        self.generator = MultiDomainEventGenerator()
        self.generator.initialize(n_customers, n_merchants, n_riders)
        self._running = False
        # Domains get weighted differently — rider GPS pings are naturally
        # much higher frequency than, say, weather observations.
        self._domain_weights = {
            "payments": 0.20, "riders_gps": 0.45, "mobile_money": 0.20,
            "clickstream": 0.14, "weather": 0.01,
        }

    def _weighted_domains(self):
        weights = [self._domain_weights.get(d, 0.2) for d in self.domains]
        total = sum(weights) or 1.0
        return [w / total for w in weights]

    def start(self, duration_seconds: Optional[int] = None) -> None:
        import random

        self._running = True
        start_time = time.time()
        total_sent = 0
        interval = 1.0 / max(1, self.events_per_second)
        weights = self._weighted_domains()
        last_weather_tick = 0.0

        logger.info(
            f"Starting multi-topic producer | domains={self.domains} | "
            f"rate={self.events_per_second}/sec"
        )

        try:
            while self._running:
                if duration_seconds and (time.time() - start_time) > duration_seconds:
                    break

                loop_start = time.time()
                domain = random.choices(self.domains, weights=weights, k=1)[0]
                topic, key_field = DOMAIN_TOPIC_MAP[domain]
                now = datetime.utcnow()

                if domain == "payments":
                    ev = self.generator.generate_payment_event(now)
                    self._send(topic, ev.dict(), key_field)
                    total_sent += 1
                elif domain == "riders_gps":
                    ev = self.generator.generate_rider_gps_event(now)
                    self._send(topic, ev.dict(), key_field)
                    total_sent += 1
                elif domain == "mobile_money":
                    ev = self.generator.generate_mobile_money_event(now)
                    self._send(topic, ev.dict(), key_field)
                    total_sent += 1
                elif domain == "clickstream":
                    for ev in self.generator.generate_clickstream_session(now):
                        self._send(topic, ev.dict(), key_field)
                        total_sent += 1
                elif domain == "weather":
                    # Weather only ticks roughly hourly, not per-loop-iteration
                    if time.time() - last_weather_tick > 3600 or last_weather_tick == 0.0:
                        for ev in self.generator.generate_weather_tick(now):
                            self._send(topic, ev.dict(), key_field)
                            total_sent += 1
                        last_weather_tick = time.time()

                if total_sent % 1000 == 0 and total_sent > 0:
                    elapsed = time.time() - start_time
                    logger.info(f"Sent {total_sent:,} events | {total_sent/elapsed:.1f}/sec")

                elapsed = time.time() - loop_start
                sleep_time = interval - elapsed
                if sleep_time > 0:
                    time.sleep(sleep_time)
        except KeyboardInterrupt:
            logger.info("Streaming stopped by user")
        finally:
            self.producer.flush()
            logger.info(f"Total events sent: {total_sent:,}")

    def _send(self, topic: str, event: dict, key_field: str) -> None:
        key = event.get(key_field) or event.get("event_id")
        self.producer.send_event(topic, event, key=key)

    def stop(self) -> None:
        self._running = False


def run_historical(args) -> None:
    from data_generator.events.multi_domain_generator import (
        MultiDomainEventGenerator, generate_historical_domain_batch,
    )

    producer = AnalygenKafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    gen = MultiDomainEventGenerator()
    gen.initialize(args.customers, args.merchants, args.riders)

    end_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    start_date = end_date - timedelta(days=args.days)

    for domain in args.domains:
        topic, key_field = DOMAIN_TOPIC_MAP[domain]
        logger.info(f"Backfilling {domain} -> {topic} for {args.days} days")
        count = 0
        for event in generate_historical_domain_batch(
            gen, domain, start_date, end_date, events_per_day=args.events_per_day
        ):
            event_dict = event.dict()
            producer.send_event(topic, event_dict, key=event_dict.get(key_field) or event_dict.get("event_id"))
            count += 1
            if count % 5000 == 0:
                producer.flush()
                logger.info(f"  {domain}: {count:,} events sent")
        producer.flush()
        logger.info(f"Completed {domain}: {count:,} total events")


def run_streaming(args) -> None:
    producer = StreamingMultiTopicProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        domains=args.domains,
        events_per_second=args.events_per_second,
        n_customers=args.customers,
        n_merchants=args.merchants,
        n_riders=args.riders,
    )
    producer.start(duration_seconds=args.duration)


def _parse_domains(value: str) -> list:
    domains = [d.strip() for d in value.split(",") if d.strip()]
    invalid = [d for d in domains if d not in DOMAIN_TOPIC_MAP]
    if invalid:
        raise argparse.ArgumentTypeError(
            f"Unknown domain(s): {invalid}. Valid: {ALL_DOMAINS}"
        )
    return domains


def main():
    parser = argparse.ArgumentParser(description="Analygen Multi-Topic Kafka Producer")
    subparsers = parser.add_subparsers(dest="mode", required=True)

    hist = subparsers.add_parser("historical")
    hist.add_argument("--domains", type=_parse_domains, default=ALL_DOMAINS)
    hist.add_argument("--days", type=int, default=30)
    hist.add_argument("--events-per-day", type=int, default=15_000)
    hist.add_argument("--customers", type=int, default=10_000)
    hist.add_argument("--merchants", type=int, default=1_000)
    hist.add_argument("--riders", type=int, default=500)

    stream = subparsers.add_parser("streaming")
    stream.add_argument("--domains", type=_parse_domains, default=ALL_DOMAINS)
    stream.add_argument("--events-per-second", type=int, default=50)
    stream.add_argument("--duration", type=int, default=None)
    stream.add_argument("--customers", type=int, default=10_000)
    stream.add_argument("--merchants", type=int, default=1_000)
    stream.add_argument("--riders", type=int, default=500)

    args = parser.parse_args()

    if args.mode == "historical":
        run_historical(args)
    elif args.mode == "streaming":
        run_streaming(args)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
