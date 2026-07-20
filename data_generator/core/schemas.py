"""
Analygen SmartCity Intelligence Platform
========================================
Event Schemas (Data Contracts)
--------------------------------
These Pydantic models ARE the data contract.
Every producer MUST produce events that validate against these schemas.
Every consumer CAN rely on these fields being present and typed correctly.

This is how real systems enforce schema governance without a paid Schema Registry.
In production you'd register these as Avro schemas in Confluent Schema Registry.
For this platform, we serialize to JSON and validate on ingestion.

Design principle: Be strict at the boundary (producers), lenient in storage (Bronze),
strict again at consumption (Silver). This is the "schema on read" pattern.
"""

from __future__ import annotations
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional, Dict, Any, List
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, validator, root_validator
import uuid


# =============================================================================
# ENUMS
# =============================================================================

class OrderStatus(str, Enum):
    PLACED = "placed"
    CONFIRMED = "confirmed"
    PREPARING = "preparing"
    PICKED_UP = "picked_up"
    IN_TRANSIT = "in_transit"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"
    REFUNDED = "refunded"


class PaymentStatus(str, Enum):
    INITIATED = "initiated"
    PENDING = "pending"
    SUCCESS = "success"
    FAILED = "failed"
    REVERSED = "reversed"
    PARTIAL_REFUND = "partial_refund"


class MoMoProvider(str, Enum):
    MTN_MOMO = "MTN_MOMO"
    TELECEL_CASH = "TELECEL_CASH"
    AIRTELTIGO = "AIRTELTIGO"
    ZEEPAY = "ZEEPAY"
    CARD = "CARD"
    CASH = "CASH"
    OTHER_MOMO = "OTHER_MOMO"


class RainfallIntensity(str, Enum):
    NONE = "none"
    LIGHT = "light"
    MODERATE = "moderate"
    HEAVY = "heavy"
    SEVERE = "severe"


# =============================================================================
# BASE EVENT (all events inherit from this)
# =============================================================================

class BaseEvent(BaseModel):
    """
    Every event in the platform carries this envelope.
    This enables:
    - Universal deduplication (event_id)
    - Late arrival detection (event_timestamp vs ingestion_timestamp)
    - Schema evolution tracking (schema_version)
    - Source attribution (source_system)
    """
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: str
    event_timestamp: datetime  # When the event happened (device time)
    schema_version: str = "1.0.0"
    source_system: str  # "mobile_app", "web", "pos_terminal", "rider_app"
    session_id: Optional[str] = None
    # Populated by ingestion layer, not producer
    ingestion_timestamp: Optional[datetime] = None
    partition_date: Optional[str] = None  # yyyy-mm-dd for Hive partitioning

    class Config:
        use_enum_values = True
        json_encoders = {
            datetime: lambda v: v.isoformat(),
            Decimal: lambda v: float(v),
        }


# =============================================================================
# LOCATION
# =============================================================================

class GeoLocation(BaseModel):
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)
    accuracy_meters: Optional[float] = None
    city: Optional[str] = None
    region_code: Optional[str] = None


# =============================================================================
# ORDER EVENTS
# =============================================================================

class OrderItem(BaseModel):
    item_id: str
    item_name: str
    category: str
    quantity: int = Field(..., ge=1)
    unit_price_ghs: Decimal = Field(..., ge=0)
    total_price_ghs: Decimal = Field(..., ge=0)
    merchant_id: str
    notes: Optional[str] = None


class OrderEvent(BaseEvent):
    """
    Represents a food order lifecycle event.
    One order generates multiple events (placed → confirmed → delivered).
    The order_id links them; event_type tells us the lifecycle stage.
    """
    event_type: str = "order"

    # Order identity
    order_id: str
    customer_id: str
    merchant_id: str
    rider_id: Optional[str] = None  # Assigned at pickup stage

    # Status
    order_status: OrderStatus

    # Location
    pickup_location: GeoLocation
    delivery_location: GeoLocation
    city: str
    region_code: str

    # Financial
    subtotal_ghs: Decimal = Field(..., ge=0)
    delivery_fee_ghs: Decimal = Field(..., ge=0)
    discount_ghs: Decimal = Field(default=Decimal("0.00"), ge=0)
    total_amount_ghs: Decimal = Field(..., ge=0)
    promo_code: Optional[str] = None

    # Items
    items: List[OrderItem]
    item_count: int = Field(..., ge=1)

    # Timing (populated as order progresses)
    estimated_delivery_minutes: Optional[int] = None
    actual_delivery_minutes: Optional[int] = None
    placed_at: Optional[datetime] = None
    confirmed_at: Optional[datetime] = None
    picked_up_at: Optional[datetime] = None
    delivered_at: Optional[datetime] = None

    # Context
    platform: str = "mobile"  # mobile, web
    is_first_order: bool = False
    weather_condition: Optional[RainfallIntensity] = None

    @validator("total_amount_ghs")
    def validate_total(cls, v, values):
        if "subtotal_ghs" in values and "delivery_fee_ghs" in values:
            expected = values["subtotal_ghs"] + values["delivery_fee_ghs"] - values.get("discount_ghs", Decimal("0"))
            if abs(float(v) - float(expected)) > 0.02:  # 2 pesewa tolerance
                raise ValueError(f"total_amount_ghs {v} doesn't match subtotal+fee-discount")
        return v


# =============================================================================
# PAYMENT EVENTS
# =============================================================================

class PaymentEvent(BaseEvent):
    """
    Mobile money and card payment events.
    Separate from order events because payments can be for non-food items
    (mobile money P2P, bill payments, etc.)
    """
    event_type: str = "payment"

    payment_id: str
    order_id: Optional[str] = None     # Null for non-order payments
    customer_id: str
    merchant_id: Optional[str] = None

    payment_status: PaymentStatus
    payment_provider: MoMoProvider
    amount_ghs: Decimal = Field(..., ge=0)
    fee_ghs: Decimal = Field(default=Decimal("0.00"), ge=0)

    # MoMo specific
    momo_reference: Optional[str] = None  # Provider's transaction ref
    phone_number_hash: Optional[str] = None  # Hashed for PII

    city: str
    region_code: str

    # Fraud signals
    is_suspected_fraud: bool = False
    fraud_score: Optional[float] = Field(None, ge=0, le=1)


# =============================================================================
# RIDER GPS EVENTS
# =============================================================================

class RiderGPSEvent(BaseEvent):
    """
    High-frequency GPS pings from rider devices.
    Generated every 30 seconds when rider is active.
    Used for: ETA calculation, route optimization, fraud detection,
              supply-demand matching, heatmap generation.
    """
    event_type: str = "rider_gps"

    rider_id: str
    order_id: Optional[str] = None  # None when idle/searching
    location: GeoLocation
    speed_kmh: float = Field(..., ge=0, le=120)
    heading_degrees: Optional[float] = Field(None, ge=0, le=360)
    rider_status: str  # idle, assigned, picking_up, delivering, returning
    battery_pct: Optional[int] = Field(None, ge=0, le=100)
    city: str


# =============================================================================
# MOBILE MONEY TRANSACTION EVENTS
# =============================================================================

class MobileMoneyEvent(BaseEvent):
    """
    Broad mobile money transaction events (beyond just food payments).
    Includes P2P, bill pay, airtime, cash-in/out.
    Used for: economic indicators, customer LTV, payment behavior modeling.
    """
    event_type: str = "mobile_money"

    transaction_id: str
    sender_id: str  # Hashed customer/user ID
    receiver_id: Optional[str] = None
    transaction_type: str  # p2p, bill_payment, airtime, food_payment, cash_out, cash_in
    provider: MoMoProvider
    amount_ghs: Decimal = Field(..., ge=0)
    fee_ghs: Decimal = Field(default=Decimal("0.00"), ge=0)
    status: PaymentStatus
    sender_city: str
    receiver_city: Optional[str] = None
    is_cross_network: bool = False  # Sending from MTN to Telecel, etc.


# =============================================================================
# CLICKSTREAM / APP EVENTS
# =============================================================================

class ClickstreamEvent(BaseEvent):
    """
    User interaction events from the mobile app.
    Used for: funnel analysis, churn prediction, UX optimization,
              recommendation systems, A/B testing.
    """
    event_type: str = "clickstream"

    customer_id: Optional[str] = None  # Null for anonymous sessions
    event_name: str  # app_open, search, view_merchant, add_to_cart, etc.
    screen_name: str
    properties: Dict[str, Any] = Field(default_factory=dict)
    city: str
    app_version: str
    os: str  # iOS, Android
    device_model: Optional[str] = None


# =============================================================================
# WEATHER EVENTS
# =============================================================================

class WeatherEvent(BaseEvent):
    """
    Weather observations per city.
    Injected into the platform to correlate with demand and operations.
    """
    event_type: str = "weather"

    city: str
    region_code: str
    temperature_celsius: float
    humidity_pct: float = Field(..., ge=0, le=100)
    rainfall_mm: float = Field(..., ge=0)
    rainfall_intensity: RainfallIntensity
    wind_speed_kmh: float = Field(..., ge=0)
    visibility_km: float = Field(..., ge=0)


# =============================================================================
# SCHEMA REGISTRY (lightweight simulation)
# =============================================================================

EVENT_SCHEMAS = {
    "orders.v1.ghana": OrderEvent,
    "payments.v1.ghana": PaymentEvent,
    "riders.gps.v1.ghana": RiderGPSEvent,
    "mobile_money.v1.ghana": MobileMoneyEvent,
    "clickstream.v1.ghana": ClickstreamEvent,
    "weather.v1.ghana": WeatherEvent,
}

TOPIC_SCHEMA_MAP = EVENT_SCHEMAS  # Alias for clarity
