"""
Integration tests: Kafka → Bronze consumer pipeline.
Requires a live local stack (docker-compose up).
Run with: pytest tests/integration/test_kafka_to_bronze.py -v --timeout=60
"""
import json
import time
import uuid
from datetime import datetime

import psycopg2
import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

KAFKA_BOOTSTRAP = "localhost:9092"
PG_CONN = "postgresql://analygen:analygen@localhost:5432/analygen"
TIMEOUT = 45  # seconds to wait for consumer to process


@pytest.fixture(scope="session")
def pg():
    conn = psycopg2.connect(PG_CONN)
    yield conn
    conn.close()


@pytest.fixture(scope="session")
def producer():
    p = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "client.id": "test_producer"})
    yield p
    p.flush(timeout=10)


def _produce(producer: Producer, topic: str, payload: dict):
    producer.produce(
        topic,
        key=payload.get("order_id", str(uuid.uuid4())).encode(),
        value=json.dumps(payload).encode(),
        on_delivery=lambda err, msg: None if not err else pytest.fail(f"Delivery failed: {err}"),
    )
    producer.flush(timeout=5)


def _wait_for_row(pg, table: str, where: str, timeout: int = TIMEOUT) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        cur = pg.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {table} WHERE {where}")
        count = cur.fetchone()[0]
        cur.close()
        pg.commit()
        if count > 0:
            return True
        time.sleep(2)
    return False


class TestOrdersKafkaToBronze:
    """Orders topic → bronze.orders table."""

    def test_order_event_lands_in_bronze(self, producer, pg):
        order_id = f"test_order_{uuid.uuid4().hex[:8]}"
        payload = {
            "event_id": str(uuid.uuid4()),
            "order_id": order_id,
            "customer_id": "cust_test_001",
            "merchant_id": "merch_test_001",
            "rider_id": "rider_test_001",
            "order_status": "placed",
            "total_amount_ghs": 45.50,
            "platform_fee_ghs": 2.28,
            "delivery_time_minutes": None,
            "city": "accra",
            "region": "greater accra",
            "event_timestamp": datetime.utcnow().isoformat(),
        }
        _produce(producer, "orders.v1.ghana", payload)
        assert _wait_for_row(pg, "bronze.orders", f"order_id = '{order_id}'"), \
            f"Order {order_id} did not appear in bronze.orders within {TIMEOUT}s"

    def test_duplicate_events_are_deduplicated(self, producer, pg):
        event_id = str(uuid.uuid4())
        order_id = f"test_dedup_{uuid.uuid4().hex[:8]}"
        payload = {
            "event_id": event_id,
            "order_id": order_id,
            "customer_id": "cust_test_002",
            "merchant_id": "merch_test_001",
            "rider_id": None,
            "order_status": "placed",
            "total_amount_ghs": 30.00,
            "platform_fee_ghs": 1.50,
            "city": "kumasi",
            "region": "ashanti",
            "event_timestamp": datetime.utcnow().isoformat(),
        }
        # Produce same event twice
        _produce(producer, "orders.v1.ghana", payload)
        _produce(producer, "orders.v1.ghana", payload)
        time.sleep(10)

        cur = pg.cursor()
        cur.execute(f"SELECT COUNT(*) FROM bronze.orders WHERE event_id = '{event_id}'")
        count = cur.fetchone()[0]
        cur.close()
        pg.commit()

        # Consumer should deduplicate on event_id
        assert count <= 1, f"Expected at most 1 row for event_id={event_id}, got {count}"


class TestPaymentsKafkaToBronze:
    def test_payment_event_lands_in_bronze(self, producer, pg):
        payment_id = f"pay_{uuid.uuid4().hex[:8]}"
        payload = {
            "payment_id": payment_id,
            "order_id": f"ord_{uuid.uuid4().hex[:8]}",
            "customer_id": "cust_test_001",
            "merchant_id": "merch_test_001",
            "payment_provider": "MTN_MOMO",
            "payment_method": "mobile_money",
            "amount_ghs": 45.50,
            "platform_fee_ghs": 2.28,
            "payment_status": "completed",
            "city": "accra",
            "region": "greater accra",
            "event_timestamp": datetime.utcnow().isoformat(),
        }
        _produce(producer, "payments.v1.ghana", payload)
        assert _wait_for_row(pg, "bronze.payments", f"payment_id = '{payment_id}'"), \
            f"Payment {payment_id} did not appear in bronze.payments"


class TestWeatherKafkaToBronze:
    def test_weather_event_lands_in_bronze(self, producer, pg):
        ts = datetime.utcnow().isoformat()
        payload = {
            "city": "accra",
            "region": "greater accra",
            "observation_timestamp": ts,
            "temperature_c": 31.5,
            "humidity_pct": 78.0,
            "rainfall_mm": 0.0,
            "wind_speed_kmh": 12.0,
            "sky_condition": "partly_cloudy",
        }
        _produce(producer, "weather.v1.ghana", payload)
        assert _wait_for_row(pg, "bronze.weather",
                             f"city = 'accra' AND observation_timestamp = '{ts}'"), \
            "Weather event did not appear in bronze.weather"
