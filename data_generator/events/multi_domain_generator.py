"""
Analygen SmartCity Intelligence Platform
========================================
Multi-Domain Event Generator
------------------------------
Generates the 5 event domains that order_generator.py does NOT cover:
  - PaymentEvent        (payments.v1.ghana)
  - RiderGPSEvent       (riders.gps.v1.ghana)
  - MobileMoneyEvent    (mobile_money.v1.ghana)
  - ClickstreamEvent    (clickstream.v1.ghana)
  - WeatherEvent        (weather.v1.ghana)

Design note: rather than duplicating OrderEventGenerator's entity-pool logic,
this module can either build its own lightweight pools (for standalone use,
e.g. seeding payments/clickstream before any orders exist) or accept an
existing OrderEventGenerator's pools via `from_order_generator()` so that
payment/rider events reference *real* customer_id/rider_id/order_id values
already in the system — this is what gives joins across topics referential
integrity in Silver/Gold.
"""

import random
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import List, Optional

from faker import Faker

from data_generator.core.schemas import (
    PaymentEvent, PaymentStatus, MoMoProvider,
    RiderGPSEvent, GeoLocation,
    MobileMoneyEvent,
    ClickstreamEvent,
    WeatherEvent, RainfallIntensity,
)
from data_generator.profiles.ghana_profiles import (
    CITY_PROFILES, CITIES, CITY_DEMAND_WEIGHTS,
    HOURLY_DEMAND, DAILY_DEMAND, MONTHLY_DEMAND,
)

fake = Faker(["en_GB", "tw_GH"])

# App/device context pools — small and fixed, like real app analytics
APP_VERSIONS = ["3.4.0", "3.4.1", "3.5.0", "3.5.2", "3.6.0"]
OS_CHOICES = ["Android", "iOS"]
ANDROID_DEVICES = ["Tecno Camon 19", "Infinix Hot 12", "Samsung A14", "itel S23", "Samsung A05"]
IOS_DEVICES = ["iPhone 11", "iPhone 12", "iPhone SE", "iPhone 13"]

CLICKSTREAM_FUNNEL = [
    ("app_open", "home"),
    ("search", "search_results"),
    ("view_merchant", "merchant_detail"),
    ("view_item", "item_detail"),
    ("add_to_cart", "cart"),
    ("apply_promo", "cart"),
    ("checkout_start", "checkout"),
    ("payment_select", "checkout"),
    ("order_confirmed", "order_tracking"),
]
# Drop-off probability at each funnel step (this is what makes funnel/churn
# analysis meaningful downstream — without realistic drop-off, every funnel
# chart in the API/dashboard would just be a flat line).
FUNNEL_DROPOFF = [0.05, 0.15, 0.20, 0.25, 0.30, 0.55, 0.20, 0.15, 0.0]

RIDER_STATUSES = ["idle", "assigned", "picking_up", "delivering", "returning"]
TRANSACTION_TYPES = ["p2p", "bill_payment", "airtime", "food_payment", "cash_out", "cash_in"]


def _rider_status_weights():
    return [0.35, 0.15, 0.10, 0.30, 0.10]


class MultiDomainEventGenerator:
    """
    Stateful generator for payments, rider GPS, mobile money, clickstream,
    and weather events.

    Usage:
        gen = MultiDomainEventGenerator()
        gen.initialize(n_customers=10_000, n_merchants=2_000, n_riders=1_000)
        event = gen.generate_payment_event()

    Or, to share entity pools with an already-initialized OrderEventGenerator
    (recommended for referential integrity across topics):
        gen = MultiDomainEventGenerator.from_order_generator(order_gen)
    """

    def __init__(self, seed: int = 42):
        random.seed(seed)
        self.customers: List[dict] = []
        self.merchants: List[dict] = []
        self.riders: List[dict] = []
        # active_orders lets payment/rider events reference real order_ids
        self.active_order_ids: List[str] = []
        # current weather state per city — mutated by generate_weather_event
        # and read by other generators, simulating shared environmental state
        self.current_weather: dict = {c: RainfallIntensity.NONE for c in CITIES}

    def initialize(self, n_customers: int = 10_000, n_merchants: int = 1_000, n_riders: int = 500):
        from data_generator.events.order_generator import (
            generate_customer_pool, generate_merchant_pool, generate_rider_pool,
        )
        self.customers = generate_customer_pool(n_customers)
        self.merchants = generate_merchant_pool(n_merchants)
        self.riders = generate_rider_pool(n_riders)
        return self

    @classmethod
    def from_order_generator(cls, order_gen) -> "MultiDomainEventGenerator":
        """Build a MultiDomainEventGenerator that shares an OrderEventGenerator's pools."""
        gen = cls()
        gen.customers = order_gen.customers
        gen.merchants = order_gen.merchants
        gen.riders = order_gen.riders
        return gen

    def register_order(self, order_id: str) -> None:
        """Track a freshly created order so payment/rider events can reference it."""
        self.active_order_ids.append(order_id)
        if len(self.active_order_ids) > 5_000:
            self.active_order_ids.pop(0)

    # =========================================================================
    # PAYMENT EVENTS
    # =========================================================================

    def generate_payment_event(self, event_timestamp: Optional[datetime] = None) -> PaymentEvent:
        ts = event_timestamp or datetime.utcnow()
        customer = random.choice(self.customers)
        order_id = random.choice(self.active_order_ids) if self.active_order_ids and random.random() < 0.85 else None
        merchant = random.choice(self.merchants) if order_id else None

        amount = Decimal(str(round(random.uniform(8.0, 350.0), 2)))
        provider = random.choices(
            list(MoMoProvider),
            weights=[0.55, 0.18, 0.12, 0.06, 0.04, 0.03, 0.02],
        )[0]
        status = random.choices(
            list(PaymentStatus),
            weights=[0.05, 0.05, 0.82, 0.05, 0.02, 0.01],
        )[0]

        # Suspected fraud signal: unusually large amount + failed/reversed status
        is_fraud = float(amount) > 280 and status in (PaymentStatus.FAILED, PaymentStatus.REVERSED) \
            and random.random() < 0.30

        return PaymentEvent(
            event_timestamp=ts,
            source_system="mobile_app",
            payment_id=f"pay_{uuid.uuid4().hex[:10]}",
            order_id=order_id,
            customer_id=customer["customer_id"],
            merchant_id=merchant["merchant_id"] if merchant else None,
            payment_status=status,
            payment_provider=provider,
            amount_ghs=amount,
            fee_ghs=Decimal(str(round(float(amount) * 0.015, 2))) if provider != MoMoProvider.CASH else Decimal("0.00"),
            momo_reference=f"MM{random.randint(10**9, 10**10 - 1)}" if provider not in (MoMoProvider.CASH, MoMoProvider.CARD) else None,
            phone_number_hash=customer["phone_hash"],
            city=customer["city"],
            region_code=customer["region_code"],
            is_suspected_fraud=is_fraud,
            fraud_score=round(random.uniform(0.6, 0.97), 3) if is_fraud else round(random.uniform(0.0, 0.15), 3),
        )

    # =========================================================================
    # RIDER GPS EVENTS
    # =========================================================================

    def generate_rider_gps_event(self, event_timestamp: Optional[datetime] = None) -> RiderGPSEvent:
        ts = event_timestamp or datetime.utcnow()
        rider = random.choice(self.riders)
        city_profile = CITY_PROFILES[rider["city"]]
        status = random.choices(RIDER_STATUSES, weights=_rider_status_weights())[0]
        order_id = (
            random.choice(self.active_order_ids)
            if status in ("assigned", "picking_up", "delivering") and self.active_order_ids
            else None
        )
        weather = self.current_weather.get(rider["city"], RainfallIntensity.NONE)
        speed = 0.0 if status == "idle" else max(0.0, random.gauss(28, 10))
        if weather in (RainfallIntensity.HEAVY, RainfallIntensity.SEVERE):
            speed *= 0.6  # riders slow down in bad weather — feeds ETA/SLA models

        return RiderGPSEvent(
            event_timestamp=ts,
            source_system="rider_app",
            rider_id=rider["rider_id"],
            order_id=order_id,
            location=GeoLocation(
                latitude=city_profile.latitude + random.uniform(-0.08, 0.08),
                longitude=city_profile.longitude + random.uniform(-0.08, 0.08),
                accuracy_meters=round(random.uniform(3, 25), 1),
                city=rider["city"],
                region_code=rider["region_code"],
            ),
            speed_kmh=round(min(speed, 95.0), 1),
            heading_degrees=round(random.uniform(0, 360), 1),
            rider_status=status,
            battery_pct=random.randint(8, 100),
            city=rider["city"],
        )

    # =========================================================================
    # MOBILE MONEY EVENTS
    # =========================================================================

    def generate_mobile_money_event(self, event_timestamp: Optional[datetime] = None) -> MobileMoneyEvent:
        ts = event_timestamp or datetime.utcnow()
        sender = random.choice(self.customers)
        txn_type = random.choices(
            TRANSACTION_TYPES, weights=[0.30, 0.15, 0.15, 0.25, 0.08, 0.07]
        )[0]
        receiver = random.choice(self.customers) if txn_type == "p2p" else None
        provider = random.choices(
            list(MoMoProvider)[:4],  # MTN/Telecel/AirtelTigo/Zeepay only — "cash"/"card" don't apply to MoMo txns
            weights=[0.55, 0.20, 0.18, 0.07],
        )[0]
        amount = Decimal(str(round(random.lognormvariate(3.5, 1.1), 2)))
        is_cross_network = bool(
            receiver and receiver["customer_id"] != sender["customer_id"]
            and random.random() < 0.25
        )

        return MobileMoneyEvent(
            event_timestamp=ts,
            source_system="momo_gateway",
            transaction_id=f"momo_{uuid.uuid4().hex[:12]}",
            sender_id=sender["customer_id"],
            receiver_id=receiver["customer_id"] if receiver else None,
            transaction_type=txn_type,
            provider=provider,
            amount_ghs=amount,
            fee_ghs=Decimal(str(round(float(amount) * random.uniform(0.005, 0.02), 2))),
            status=random.choices(
                list(PaymentStatus), weights=[0.04, 0.04, 0.85, 0.04, 0.02, 0.01]
            )[0],
            sender_city=sender["city"],
            receiver_city=receiver["city"] if receiver else None,
            is_cross_network=is_cross_network,
        )

    # =========================================================================
    # CLICKSTREAM EVENTS
    # =========================================================================

    def generate_clickstream_session(
        self, event_timestamp: Optional[datetime] = None
    ) -> List[ClickstreamEvent]:
        """
        Generate one realistic app session as a list of funnel events with
        drop-off — a session rarely makes it all the way to order_confirmed.
        """
        ts = event_timestamp or datetime.utcnow()
        is_anonymous = random.random() < 0.20
        customer = None if is_anonymous else random.choice(self.customers)
        city = customer["city"] if customer else random.choices(CITIES, weights=CITY_DEMAND_WEIGHTS, k=1)[0]
        session_id = str(uuid.uuid4())
        os_choice = random.choices(OS_CHOICES, weights=[0.78, 0.22])[0]
        device = random.choice(ANDROID_DEVICES if os_choice == "Android" else IOS_DEVICES)
        app_version = random.choices(APP_VERSIONS, weights=[0.05, 0.05, 0.15, 0.30, 0.45])[0]

        events = []
        cursor = ts
        for (event_name, screen), dropoff in zip(CLICKSTREAM_FUNNEL, FUNNEL_DROPOFF):
            cursor += timedelta(seconds=random.randint(2, 45))
            events.append(ClickstreamEvent(
                event_timestamp=cursor,
                source_system="mobile_app",
                session_id=session_id,
                customer_id=customer["customer_id"] if customer else None,
                event_name=event_name,
                screen_name=screen,
                properties=self._funnel_properties(event_name),
                city=city,
                app_version=app_version,
                os=os_choice,
                device_model=device,
            ))
            if random.random() < dropoff:
                break  # user abandoned the session at this step
        return events

    def _funnel_properties(self, event_name: str) -> dict:
        if event_name == "search":
            return {"query": random.choice(["jollof", "pizza", "waakye", "burger", "kebab"])}
        if event_name == "view_merchant":
            return {"merchant_id": random.choice(self.merchants)["merchant_id"]} if self.merchants else {}
        if event_name == "apply_promo":
            return {"promo_code": random.choice(["WELCOME10", "SAVE20", "FRIYAY15"])}
        if event_name == "payment_select":
            return {"provider": random.choice(["MTN_MOMO", "CARD", "TELECEL_CASH"])}
        return {}

    # =========================================================================
    # WEATHER EVENTS
    # =========================================================================

    def generate_weather_event(self, city: str, event_timestamp: Optional[datetime] = None) -> WeatherEvent:
        """
        Generate one weather observation for a city and update internal
        weather state so subsequent rider/order generation reacts to it.
        """
        ts = event_timestamp or datetime.utcnow()
        profile = CITY_PROFILES[city]
        month = ts.month

        # Ghana has two rainy seasons (Apr-Jul major, Sep-Oct minor) — heavier
        # in the south (Accra/Tema/Takoradi), lighter/more erratic in the north (Tamale).
        is_rainy_season = month in (4, 5, 6, 7, 9, 10)
        is_northern = profile.region_code in ("GHA-NR",)
        rain_prob = (0.35 if is_rainy_season else 0.08) * (0.7 if is_northern else 1.0)

        if random.random() < rain_prob:
            intensity = random.choices(
                [RainfallIntensity.LIGHT, RainfallIntensity.MODERATE,
                 RainfallIntensity.HEAVY, RainfallIntensity.SEVERE],
                weights=[0.5, 0.3, 0.15, 0.05],
            )[0]
        else:
            intensity = RainfallIntensity.NONE

        rainfall_mm = {
            RainfallIntensity.NONE: 0.0,
            RainfallIntensity.LIGHT: random.uniform(0.1, 4),
            RainfallIntensity.MODERATE: random.uniform(4, 15),
            RainfallIntensity.HEAVY: random.uniform(15, 40),
            RainfallIntensity.SEVERE: random.uniform(40, 90),
        }[intensity]

        base_temp = 32.0 if not is_northern else 36.0
        temp = base_temp - (rainfall_mm * 0.12) + random.uniform(-2, 2)

        self.current_weather[city] = intensity

        return WeatherEvent(
            event_timestamp=ts,
            source_system="weather_station",
            city=city,
            region_code=profile.region_code,
            temperature_celsius=round(temp, 1),
            humidity_pct=round(min(100, 55 + rainfall_mm * 1.2 + random.uniform(-5, 5)), 1),
            rainfall_mm=round(rainfall_mm, 1),
            rainfall_intensity=intensity,
            wind_speed_kmh=round(random.uniform(3, 25) + (10 if intensity == RainfallIntensity.SEVERE else 0), 1),
            visibility_km=round(max(0.5, 15 - rainfall_mm * 0.25), 1),
        )

    def generate_weather_tick(self, event_timestamp: Optional[datetime] = None) -> List[WeatherEvent]:
        """One weather observation per city — call hourly in streaming/batch mode."""
        return [self.generate_weather_event(c, event_timestamp) for c in CITIES]


# =============================================================================
# BATCH GENERATION (historical backfill, mirrors order_generator.generate_batch)
# =============================================================================

def generate_historical_domain_batch(
    gen: MultiDomainEventGenerator,
    domain: str,
    start_date: datetime,
    end_date: datetime,
    events_per_day: int = 20_000,
):
    """
    Yields events for one domain across a date range, respecting the same
    hourly/daily/monthly demand curves used for orders so all topics tell
    a consistent story when joined in Silver/Gold.

    domain: one of "payments", "riders_gps", "mobile_money", "clickstream", "weather"
    """
    current = start_date
    while current < end_date:
        day_demand = DAILY_DEMAND[current.weekday()] * MONTHLY_DEMAND[current.month]
        day_count = int(events_per_day * day_demand)

        if domain == "weather":
            # Weather doesn't scale with order demand — one tick per city per ~3h
            for hour in range(0, 24, 3):
                ts = current.replace(hour=hour, minute=0, second=0)
                for ev in gen.generate_weather_tick(ts):
                    yield ev
            current += timedelta(days=1)
            continue

        for _ in range(day_count):
            hour = random.choices(list(HOURLY_DEMAND.keys()), weights=list(HOURLY_DEMAND.values()), k=1)[0]
            ts = current.replace(hour=hour, minute=random.randint(0, 59), second=random.randint(0, 59))

            if domain == "payments":
                yield gen.generate_payment_event(ts)
            elif domain == "riders_gps":
                yield gen.generate_rider_gps_event(ts)
            elif domain == "mobile_money":
                yield gen.generate_mobile_money_event(ts)
            elif domain == "clickstream":
                for ev in gen.generate_clickstream_session(ts):
                    yield ev
            else:
                raise ValueError(f"Unknown domain: {domain}")

        current += timedelta(days=1)
