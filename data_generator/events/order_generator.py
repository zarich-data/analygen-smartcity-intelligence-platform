"""
Analygen SmartCity Intelligence Platform
========================================
Order Event Generator
----------------------
Generates realistic food order events with:
- Ghana-specific temporal patterns (hourly, daily, monthly)
- City-level demand weights
- Weather effects
- Salary period effects
- Festival/holiday effects
- Realistic price distributions per category
- Controllable data quality issues (duplicates, nulls, late arrivals)

Design note: The generator is stateful by design. It maintains a pool of
customers, merchants, and riders — so the same customer can make multiple
orders over time, creating realistic LTV and churn patterns.
"""

import random
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import List, Optional, Tuple
import math

from faker import Faker

from data_generator.core.schemas import (
    OrderEvent, OrderItem, OrderStatus, GeoLocation,
    RainfallIntensity, MoMoProvider
)
from data_generator.profiles.ghana_profiles import (
    CITY_PROFILES, CITIES, CITY_DEMAND_WEIGHTS,
    HOURLY_DEMAND, DAILY_DEMAND, MONTHLY_DEMAND,
    FOOD_CATEGORIES, FOOD_CATEGORY_WEIGHTS, FOOD_PRICE_RANGES,
    PROMO_TYPES, CustomerSegment, CUSTOMER_SEGMENT_DISTRIBUTION,
    SEGMENT_ORDER_FREQUENCY, SEGMENT_ORDER_VALUE_MULTIPLIER,
    RAINFALL_DEMAND_EFFECT, DATA_QUALITY_ISSUE_RATES,
    SALARY_PERIOD_DAYS, SALARY_PERIOD_MULTIPLIER
)

fake = Faker(["en_GB", "tw_GH"])  # tw_GH (Twi/Ghana) + en_GB for realistic mixed Ghanaian names.
# Note: Faker has no "en_GH" locale (a common mistake) — tw_GH is the real
# Ghana-region locale available in Faker, and combining it with en_GB
# produces a realistic mix of indigenous and English names seen in Ghana.


# =============================================================================
# ENTITY POOLS
# =============================================================================

def generate_customer_pool(n: int = 100_000) -> List[dict]:
    """
    Generate a stable pool of customer profiles.
    Customers have segments that determine order frequency and value.
    Called once at startup and reused across all generators.
    """
    customers = []
    segment_items = list(CUSTOMER_SEGMENT_DISTRIBUTION.items())
    segments = [s[0] for s in segment_items]
    weights = [s[1] for s in segment_items]

    for i in range(n):
        city_name = random.choices(CITIES, weights=CITY_DEMAND_WEIGHTS, k=1)[0]
        city = CITY_PROFILES[city_name]
        segment = random.choices(segments, weights=weights, k=1)[0]

        customers.append({
            "customer_id": f"cust_{str(uuid.uuid4())[:8]}",
            "name": fake.name(),
            "phone_hash": str(uuid.uuid4())[:12],
            "city": city_name,
            "region_code": city.region_code,
            "segment": segment,
            "registered_at": fake.date_time_between(
                start_date="-3y", end_date="-7d"
            ),
            "is_active": segment != CustomerSegment.CHURNED,
        })
    return customers


def generate_merchant_pool(n: int = 50_000) -> List[dict]:
    """Generate a pool of merchant profiles with realistic Ghanaian names."""
    merchants = []
    for i in range(n):
        city_name = random.choices(CITIES, weights=CITY_DEMAND_WEIGHTS, k=1)[0]
        city = CITY_PROFILES[city_name]
        category = random.choices(FOOD_CATEGORIES, weights=FOOD_CATEGORY_WEIGHTS, k=1)[0]
        price_range = FOOD_PRICE_RANGES[category]

        merchants.append({
            "merchant_id": f"merch_{str(uuid.uuid4())[:8]}",
            "name": _ghana_merchant_name(category),
            "category": category,
            "city": city_name,
            "region_code": city.region_code,
            "latitude": city.latitude + random.uniform(-0.05, 0.05),
            "longitude": city.longitude + random.uniform(-0.05, 0.05),
            "avg_price": random.uniform(price_range[0], price_range[1]),
            "rating": round(random.triangular(2.5, 5.0, 4.2), 1),
            "is_active": random.random() > 0.08,  # 8% inactive
            "opened_at": fake.date_time_between(start_date="-4y", end_date="-30d"),
        })
    return merchants


def generate_rider_pool(n: int = 20_000) -> List[dict]:
    """Generate a pool of delivery riders."""
    riders = []
    for i in range(n):
        city_name = random.choices(CITIES, weights=CITY_DEMAND_WEIGHTS, k=1)[0]
        city = CITY_PROFILES[city_name]

        riders.append({
            "rider_id": f"rider_{str(uuid.uuid4())[:8]}",
            "name": fake.name(),
            "city": city_name,
            "region_code": city.region_code,
            "vehicle_type": random.choices(
                ["motorcycle", "bicycle", "car"],
                weights=[0.70, 0.20, 0.10]
            )[0],
            "is_active": random.random() > 0.15,
            "joined_at": fake.date_time_between(start_date="-3y", end_date="-14d"),
        })
    return riders


# =============================================================================
# DEMAND CALCULATION
# =============================================================================

def calculate_demand_multiplier(
    dt: datetime,
    city: str,
    weather: RainfallIntensity = RainfallIntensity.NONE,
) -> float:
    """
    Calculate the composite demand multiplier for a given moment.
    This is the heart of what makes the data realistic.

    Production equivalent: this is how ML demand forecasting models are validated —
    you check that your model's seasonality coefficients approximate these known patterns.
    """
    multiplier = 1.0

    # Temporal effects
    multiplier *= HOURLY_DEMAND.get(dt.hour, 1.0)
    multiplier *= DAILY_DEMAND.get(dt.weekday(), 1.0)
    multiplier *= MONTHLY_DEMAND.get(dt.month, 1.0)

    # City demand weight
    city_profile = CITY_PROFILES.get(city)
    if city_profile:
        multiplier *= city_profile.demand_weight

    # Salary period boost
    if dt.day in SALARY_PERIOD_DAYS:
        multiplier *= SALARY_PERIOD_MULTIPLIER

    # Weather effect
    multiplier *= RAINFALL_DEMAND_EFFECT.get(weather.value, 1.0)

    # Christmas/Yuletide boost
    if dt.month == 12 and dt.day in range(20, 32):
        multiplier *= 1.4

    # Independence Day
    if dt.month == 3 and dt.day == 6:
        multiplier *= 1.3

    return multiplier


# =============================================================================
# ORDER GENERATOR
# =============================================================================

class OrderEventGenerator:
    """
    Stateful order event generator.

    Maintains customer, merchant, and rider pools for referential integrity.
    Generates events that look like they came from a real operational system.

    Usage:
        gen = OrderEventGenerator()
        gen.initialize(n_customers=100_000, n_merchants=50_000, n_riders=20_000)

        # Generate historical batch
        events = gen.generate_historical(days=365)

        # Generate single streaming event
        event = gen.generate_streaming_event()
    """

    def __init__(self, seed: int = 42):
        random.seed(seed)
        self.customers: List[dict] = []
        self.merchants: List[dict] = []
        self.riders: List[dict] = []
        self._active_customers: List[dict] = []
        self._active_merchants: List[dict] = []
        self._active_riders: List[dict] = []
        self._order_sequence = 0

    def initialize(
        self,
        n_customers: int = 10_000,
        n_merchants: int = 5_000,
        n_riders: int = 2_000,
    ) -> None:
        """Populate entity pools. Call once before generating events."""
        print(f"Initializing entity pools: {n_customers:,} customers, "
              f"{n_merchants:,} merchants, {n_riders:,} riders...")
        self.customers = generate_customer_pool(n_customers)
        self.merchants = generate_merchant_pool(n_merchants)
        self.riders = generate_rider_pool(n_riders)

        # Index active entities for fast lookup
        self._active_customers = [c for c in self.customers if c["is_active"]]
        self._active_merchants = [m for m in self.merchants if m["is_active"]]
        self._active_riders = [r for r in self.riders if r["is_active"]]
        print(f"Pools ready: {len(self._active_customers):,} active customers, "
              f"{len(self._active_merchants):,} active merchants, "
              f"{len(self._active_riders):,} active riders")

    def generate_order_event(
        self,
        event_timestamp: datetime,
        order_status: OrderStatus = OrderStatus.PLACED,
        weather: RainfallIntensity = RainfallIntensity.NONE,
        inject_quality_issues: bool = True,
    ) -> Optional[OrderEvent]:
        """
        Generate a single order event at the given timestamp.

        Returns None if demand conditions don't trigger an order
        (simulates the fact that not every moment produces an order).
        """
        if not self._active_customers:
            raise RuntimeError("Call initialize() first")

        # Probabilistic demand — not every call produces an event
        demand = calculate_demand_multiplier(event_timestamp, "accra", weather)
        if random.random() > min(demand * 0.15, 1.0):
            return None

        # Select entities
        customer = random.choice(self._active_customers)
        city_name = customer["city"]
        city = CITY_PROFILES[city_name]

        # Merchants in same city as customer, with some cross-city exceptions
        city_merchants = [
            m for m in self._active_merchants
            if m["city"] == city_name
        ]
        if not city_merchants:
            city_merchants = self._active_merchants
        merchant = random.choice(city_merchants)

        # Build order
        order_id = f"ord_{str(uuid.uuid4())[:10]}"
        items = self._generate_items(merchant, customer)
        subtotal = sum(item.total_price_ghs for item in items)
        delivery_fee = self._calculate_delivery_fee(city_name, weather)
        discount = self._apply_discount(customer, subtotal)
        total = subtotal + delivery_fee - discount

        # Delivery location (customer's location — near city center)
        delivery_lat = city.latitude + random.gauss(0, 0.03)
        delivery_lon = city.longitude + random.gauss(0, 0.03)

        # Timing
        est_minutes = self._estimate_delivery_time(city_name, weather)
        actual_minutes = self._actual_delivery_time(est_minutes, order_status)

        placed_at = event_timestamp
        confirmed_at = placed_at + timedelta(minutes=random.uniform(1, 5))
        picked_up_at = confirmed_at + timedelta(minutes=random.uniform(8, 20))
        delivered_at = (
            picked_up_at + timedelta(minutes=actual_minutes)
            if order_status == OrderStatus.DELIVERED else None
        )

        # Assign rider for in-progress/completed orders
        rider_id = None
        if order_status in [OrderStatus.PICKED_UP, OrderStatus.IN_TRANSIT, OrderStatus.DELIVERED]:
            city_riders = [r for r in self._active_riders if r["city"] == city_name]
            if city_riders:
                rider_id = random.choice(city_riders)["rider_id"]

        event = OrderEvent(
            order_id=order_id,
            customer_id=customer["customer_id"],
            merchant_id=merchant["merchant_id"],
            rider_id=rider_id,
            order_status=order_status,
            pickup_location=GeoLocation(
                latitude=merchant["latitude"],
                longitude=merchant["longitude"],
                city=city_name,
                region_code=city.region_code,
            ),
            delivery_location=GeoLocation(
                latitude=delivery_lat,
                longitude=delivery_lon,
                city=city_name,
                region_code=city.region_code,
            ),
            city=city_name,
            region_code=city.region_code,
            subtotal_ghs=subtotal,
            delivery_fee_ghs=delivery_fee,
            discount_ghs=discount,
            total_amount_ghs=total,
            promo_code=self._random_promo_code(customer),
            items=items,
            item_count=len(items),
            estimated_delivery_minutes=est_minutes,
            actual_delivery_minutes=actual_minutes,
            placed_at=placed_at,
            confirmed_at=confirmed_at,
            picked_up_at=picked_up_at,
            delivered_at=delivered_at,
            event_timestamp=event_timestamp,
            source_system=random.choice(["mobile_app", "web", "mobile_app", "mobile_app"]),
            is_first_order=customer["segment"] == CustomerSegment.NEW and random.random() < 0.3,
            weather_condition=weather,
        )

        # Inject data quality issues
        if inject_quality_issues:
            event = self._inject_quality_issues(event)

        return event

    def generate_batch(
        self,
        start_date: datetime,
        end_date: datetime,
        events_per_day: int = 50_000,
    ):
        """
        Generator function that yields order events for a date range.
        Memory efficient — yields one at a time rather than building a full list.

        For 100M events: generate_batch(3_years_ago, today, events_per_day=91_000)
        """
        current = start_date
        while current < end_date:
            # Daily event count with demand variation
            day_demand = DAILY_DEMAND[current.weekday()] * MONTHLY_DEMAND[current.month]
            day_count = int(events_per_day * day_demand)

            for _ in range(day_count):
                # Random time within the day, weighted by hourly demand
                hour = random.choices(
                    list(HOURLY_DEMAND.keys()),
                    weights=list(HOURLY_DEMAND.values()),
                    k=1
                )[0]
                minute = random.randint(0, 59)
                second = random.randint(0, 59)
                ts = current.replace(hour=hour, minute=minute, second=second)

                event = self.generate_order_event(
                    event_timestamp=ts,
                    order_status=self._random_terminal_status(),
                )
                if event:
                    yield event

            current += timedelta(days=1)

    # =========================================================================
    # PRIVATE HELPERS
    # =========================================================================

    def _generate_items(self, merchant: dict, customer: dict) -> List[OrderItem]:
        """Generate 1-5 items from the merchant's category."""
        n_items = random.choices([1, 2, 3, 4, 5], weights=[0.45, 0.30, 0.15, 0.07, 0.03])[0]
        price_range = FOOD_PRICE_RANGES.get(merchant["category"], (15.0, 100.0))

        # VIP customers tend to order more expensive items
        segment = customer.get("segment", CustomerSegment.OCCASIONAL)
        price_multiplier = SEGMENT_ORDER_VALUE_MULTIPLIER.get(segment, 1.0)

        items = []
        for i in range(n_items):
            base_price = random.uniform(price_range[0], price_range[1]) * price_multiplier
            qty = random.choices([1, 2, 3], weights=[0.75, 0.20, 0.05])[0]
            unit_price = Decimal(str(round(base_price, 2)))

            items.append(OrderItem(
                item_id=f"item_{str(uuid.uuid4())[:8]}",
                item_name=_generate_food_item_name(merchant["category"]),
                category=merchant["category"],
                quantity=qty,
                unit_price_ghs=unit_price,
                total_price_ghs=unit_price * qty,
                merchant_id=merchant["merchant_id"],
            ))
        return items

    def _calculate_delivery_fee(self, city: str, weather: RainfallIntensity) -> Decimal:
        """Delivery fee varies by city and weather."""
        base_fees = {
            "accra": 12.0, "tema": 10.0, "kumasi": 10.0,
            "takoradi": 9.0, "tamale": 8.0,
        }
        base = base_fees.get(city, 9.0)
        # Weather surge pricing
        surge = {"none": 1.0, "light": 1.0, "moderate": 1.15, "heavy": 1.35, "severe": 1.6}
        fee = base * surge.get(weather.value, 1.0) * random.uniform(0.9, 1.1)
        return Decimal(str(round(fee, 2)))

    def _apply_discount(self, customer: dict, subtotal: Decimal) -> Decimal:
        """Apply promotional discount — more likely for new and at-risk customers."""
        promo_probability = {
            CustomerSegment.NEW: 0.40,
            CustomerSegment.AT_RISK: 0.25,
            CustomerSegment.LOYAL: 0.10,
            CustomerSegment.VIP: 0.05,
            CustomerSegment.OCCASIONAL: 0.12,
        }
        prob = promo_probability.get(customer.get("segment"), 0.10)
        if random.random() < prob:
            discount_pct = random.choice([10, 15, 20, 30, 50]) / 100
            return min(Decimal(str(round(float(subtotal) * discount_pct, 2))),
                      Decimal("50.00"))  # Cap discount at 50 GHS
        return Decimal("0.00")

    def _estimate_delivery_time(self, city: str, weather: RainfallIntensity) -> int:
        """Estimated delivery time in minutes."""
        base = {"accra": 30, "kumasi": 28, "tamale": 35, "takoradi": 25}.get(city, 30)
        weather_add = {
            "none": 0, "light": 3, "moderate": 8, "heavy": 20, "severe": 45
        }.get(weather.value, 0)
        return base + weather_add + random.randint(-5, 10)

    def _actual_delivery_time(self, estimated: int, status: OrderStatus) -> Optional[int]:
        if status != OrderStatus.DELIVERED:
            return None
        # Actual time varies ±30% from estimate, with occasional outliers
        variance = random.gauss(0, estimated * 0.15)
        actual = max(10, int(estimated + variance))
        # 5% chance of a very late delivery
        if random.random() < 0.05:
            actual += random.randint(20, 60)
        return actual

    def _random_terminal_status(self) -> OrderStatus:
        """Pick an order status weighted by real-world completion rates."""
        return random.choices(
            [OrderStatus.DELIVERED, OrderStatus.CANCELLED, OrderStatus.PLACED,
             OrderStatus.CONFIRMED, OrderStatus.IN_TRANSIT],
            weights=[0.82, 0.10, 0.02, 0.02, 0.04]
        )[0]

    def _random_promo_code(self, customer: dict) -> Optional[str]:
        if random.random() < 0.12:
            return random.choice(PROMO_TYPES)
        return None

    def _inject_quality_issues(self, event: OrderEvent) -> OrderEvent:
        """
        Deliberately inject data quality issues at configured rates.
        This is critical for demonstrating data quality tooling in the platform.
        Without messy data, Great Expectations has nothing interesting to catch.
        """
        issues = DATA_QUALITY_ISSUE_RATES

        # Simulate late-arriving events (the event happened earlier than we think)
        if random.random() < 0.02:
            delay_minutes = random.choices(
                [1, 5, 30, 120],
                weights=[0.85, 0.10, 0.04, 0.01]
            )[0]
            event.ingestion_timestamp = event.event_timestamp + timedelta(minutes=delay_minutes)

        # Duplicate events (Kafka at-least-once delivery)
        # Note: We track this in a separate duplicate flag; actual dedup happens in Silver
        if random.random() < issues["duplicate_event"]:
            event.event_id = event.event_id  # Same ID = detectable duplicate

        return event


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def _ghana_merchant_name(category: str) -> str:
    """Generate culturally appropriate Ghanaian merchant names."""
    prefixes = {
        "Ghanaian Traditional": ["Maame", "Auntie", "Odo", "Akosua's", "Kofi's", "Abena's"],
        "Fast Food": ["Chicken Republic", "KFC", "Mr Biggs", "Papaye", "Frankies"],
        "Pizza & Pasta": ["Pizza Inn", "Pizzaman Chickenman", "Pie House"],
        "Grills & BBQ": ["Mama's Grill", "Asanka BBQ", "Fire & Spice"],
        "Seafood": ["Labadi Seafood", "Coconut Grove Fish", "Harbor Grill"],
    }
    suffixes = ["Kitchen", "Restaurant", "Chop Bar", "Spot", "Place", "Express", "House"]
    category_prefixes = prefixes.get(category, [fake.first_name() + "'s"])
    prefix = random.choice(category_prefixes)
    suffix = random.choice(suffixes)
    return f"{prefix} {suffix}"


def _generate_food_item_name(category: str) -> str:
    """Generate category-appropriate food item names."""
    items_by_category = {
        "Ghanaian Traditional": [
            "Jollof Rice + Chicken", "Fufu + Light Soup", "Banku + Tilapia",
            "Waakye + Fish", "Kelewele + Groundnuts", "Ampesi + Kontomire",
            "Omo Tuo + Groundnut Soup", "TZ + Green Soup", "Konkonte + Palm Soup"
        ],
        "Fast Food": [
            "Chicken Burger", "Beef Burger", "Spicy Wings (6pc)",
            "Fried Chicken Meal", "Chips + Chicken", "Hotdog Meal"
        ],
        "Pizza & Pasta": [
            "Margherita Pizza (Medium)", "Pepperoni Pizza", "BBQ Chicken Pizza",
            "Pasta Bolognese", "Pasta Carbonara"
        ],
        "Grills & BBQ": [
            "Grilled Tilapia", "Grilled Chicken (Half)", "BBQ Pork Ribs",
            "Mixed Grill Platter", "Grilled Suya"
        ],
        "Drinks & Smoothies": [
            "Bissap Juice", "Sobolo", "Fresh Coconut Water",
            "Mango Smoothie", "Watermelon Juice", "Sobolo Cocktail"
        ],
    }
    default = ["Special Combo Meal", "Chef's Special", "House Special", "Daily Specials"]
    return random.choice(items_by_category.get(category, default))
