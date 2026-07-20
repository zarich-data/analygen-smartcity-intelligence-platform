"""
Offline baseline-schema writer. The canonical generator is schema_registry.py
(`python -m kafka.schemas.schema_registry export`), which introspects the
live Pydantic models directly and should be re-run after any model change.
This file hand-encodes the same shapes as a *committed baseline* so the repo
ships with schema files even before anyone has run `pip install` + export in
an environment with network access to fetch pydantic.
"""
import json
from pathlib import Path

OUT = Path(__file__).parent

BASE_ENVELOPE = {
    "event_id": {"type": "string"},
    "event_type": {"type": "string"},
    "event_timestamp": {"type": "string", "format": "date-time"},
    "schema_version": {"type": "string", "default": "1.0.0"},
    "source_system": {"type": "string"},
    "session_id": {"type": "string"},
    "ingestion_timestamp": {"type": "string", "format": "date-time"},
    "partition_date": {"type": "string"},
}
BASE_REQUIRED = ["event_type", "event_timestamp", "source_system"]

GEO = {
    "type": "object",
    "properties": {
        "latitude": {"type": "number"},
        "longitude": {"type": "number"},
        "accuracy_meters": {"type": "number"},
        "city": {"type": "string"},
        "region_code": {"type": "string"},
    },
    "required": ["latitude", "longitude"],
}

SCHEMAS = {
    "orders.v1.ghana": {
        "title": "OrderEvent",
        "properties": {
            **BASE_ENVELOPE,
            "order_id": {"type": "string"},
            "customer_id": {"type": "string"},
            "merchant_id": {"type": "string"},
            "rider_id": {"type": "string"},
            "order_status": {"type": "string", "enum": [
                "placed", "confirmed", "preparing", "picked_up",
                "in_transit", "delivered", "cancelled", "refunded"]},
            "pickup_location": GEO,
            "delivery_location": GEO,
            "city": {"type": "string"},
            "region_code": {"type": "string"},
            "subtotal_ghs": {"type": "number"},
            "delivery_fee_ghs": {"type": "number"},
            "discount_ghs": {"type": "number", "default": 0.0},
            "total_amount_ghs": {"type": "number"},
            "promo_code": {"type": "string"},
            "items": {"type": "array", "items": {"type": "object"}},
            "item_count": {"type": "integer"},
            "estimated_delivery_minutes": {"type": "integer"},
            "actual_delivery_minutes": {"type": "integer"},
            "placed_at": {"type": "string", "format": "date-time"},
            "confirmed_at": {"type": "string", "format": "date-time"},
            "picked_up_at": {"type": "string", "format": "date-time"},
            "delivered_at": {"type": "string", "format": "date-time"},
            "platform": {"type": "string", "default": "mobile"},
            "is_first_order": {"type": "boolean", "default": False},
            "weather_condition": {"type": "string"},
        },
        "required": BASE_REQUIRED + [
            "order_id", "customer_id", "merchant_id", "order_status",
            "pickup_location", "delivery_location", "city", "region_code",
            "subtotal_ghs", "delivery_fee_ghs", "total_amount_ghs",
            "items", "item_count",
        ],
    },
    "payments.v1.ghana": {
        "title": "PaymentEvent",
        "properties": {
            **BASE_ENVELOPE,
            "payment_id": {"type": "string"},
            "order_id": {"type": "string"},
            "customer_id": {"type": "string"},
            "merchant_id": {"type": "string"},
            "payment_status": {"type": "string", "enum": [
                "initiated", "pending", "success", "failed", "reversed", "partial_refund"]},
            "payment_provider": {"type": "string", "enum": [
                "MTN_MOMO", "TELECEL_CASH", "AIRTELTIGO", "ZEEPAY", "CARD", "CASH", "OTHER_MOMO"]},
            "amount_ghs": {"type": "number"},
            "fee_ghs": {"type": "number", "default": 0.0},
            "momo_reference": {"type": "string"},
            "phone_number_hash": {"type": "string"},
            "city": {"type": "string"},
            "region_code": {"type": "string"},
            "is_suspected_fraud": {"type": "boolean", "default": False},
            "fraud_score": {"type": "number"},
        },
        "required": BASE_REQUIRED + [
            "payment_id", "customer_id", "payment_status", "payment_provider",
            "amount_ghs", "city", "region_code",
        ],
    },
    "riders.gps.v1.ghana": {
        "title": "RiderGPSEvent",
        "properties": {
            **BASE_ENVELOPE,
            "rider_id": {"type": "string"},
            "order_id": {"type": "string"},
            "location": GEO,
            "speed_kmh": {"type": "number"},
            "heading_degrees": {"type": "number"},
            "rider_status": {"type": "string"},
            "battery_pct": {"type": "integer"},
            "city": {"type": "string"},
        },
        "required": BASE_REQUIRED + [
            "rider_id", "location", "speed_kmh", "rider_status", "city",
        ],
    },
    "mobile_money.v1.ghana": {
        "title": "MobileMoneyEvent",
        "properties": {
            **BASE_ENVELOPE,
            "transaction_id": {"type": "string"},
            "sender_id": {"type": "string"},
            "receiver_id": {"type": "string"},
            "transaction_type": {"type": "string"},
            "provider": {"type": "string", "enum": [
                "MTN_MOMO", "TELECEL_CASH", "AIRTELTIGO", "ZEEPAY", "CARD", "CASH", "OTHER_MOMO"]},
            "amount_ghs": {"type": "number"},
            "fee_ghs": {"type": "number", "default": 0.0},
            "status": {"type": "string", "enum": [
                "initiated", "pending", "success", "failed", "reversed", "partial_refund"]},
            "sender_city": {"type": "string"},
            "receiver_city": {"type": "string"},
            "is_cross_network": {"type": "boolean", "default": False},
        },
        "required": BASE_REQUIRED + [
            "transaction_id", "sender_id", "transaction_type", "provider",
            "amount_ghs", "status", "sender_city",
        ],
    },
    "clickstream.v1.ghana": {
        "title": "ClickstreamEvent",
        "properties": {
            **BASE_ENVELOPE,
            "customer_id": {"type": "string"},
            "event_name": {"type": "string"},
            "screen_name": {"type": "string"},
            "properties": {"type": "object"},
            "city": {"type": "string"},
            "app_version": {"type": "string"},
            "os": {"type": "string"},
            "device_model": {"type": "string"},
        },
        "required": BASE_REQUIRED + [
            "event_name", "screen_name", "city", "app_version", "os",
        ],
    },
    "weather.v1.ghana": {
        "title": "WeatherEvent",
        "properties": {
            **BASE_ENVELOPE,
            "city": {"type": "string"},
            "region_code": {"type": "string"},
            "temperature_celsius": {"type": "number"},
            "humidity_pct": {"type": "number"},
            "rainfall_mm": {"type": "number"},
            "rainfall_intensity": {"type": "string", "enum": [
                "none", "light", "moderate", "heavy", "severe"]},
            "wind_speed_kmh": {"type": "number"},
            "visibility_km": {"type": "number"},
        },
        "required": BASE_REQUIRED + [
            "city", "region_code", "temperature_celsius", "humidity_pct",
            "rainfall_mm", "rainfall_intensity", "wind_speed_kmh", "visibility_km",
        ],
    },
}

for topic, schema in SCHEMAS.items():
    doc = {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": schema["title"],
        "type": "object",
        "properties": schema["properties"],
        "required": schema["required"],
        "x-analygen-topic": topic,
        "x-analygen-compatibility": "BACKWARD",
    }
    out_path = OUT / f"{topic}.schema.json"
    with open(out_path, "w") as f:
        json.dump(doc, f, indent=2)
    print(f"wrote {out_path}")
