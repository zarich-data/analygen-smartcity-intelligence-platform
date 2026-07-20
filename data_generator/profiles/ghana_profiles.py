"""
Analygen SmartCity Intelligence Platform
========================================
Ghana Behavioral Profiles
--------------------------
This module encodes the real-world behavioral patterns that make synthetic data
believable. Without this, you get uniform random noise. With it, you get data
that tells a story: MoMo peaks on Fridays, orders drop during Ramadan,
Accra has 3x the demand of Tamale, fuel price spikes kill delivery margins.

Every constant here should be defensible in an interview:
"Why does your data show 40% order drop on Sundays in Kumasi?"
"Because retail traffic in Kumasi shifts to church attendance on Sunday mornings,
 and our merchant dataset reflects predominantly food courts near market zones."
"""

from dataclasses import dataclass, field
from typing import Dict, List, Tuple
from enum import Enum


# =============================================================================
# GHANA REGIONS AND CITIES
# =============================================================================

@dataclass
class CityProfile:
    city_id: str
    name: str
    region_code: str
    region_name: str
    latitude: float
    longitude: float
    population: int
    city_type: str  # metropolitan, urban, peri-urban, rural
    # Demand weight relative to Accra = 1.0
    demand_weight: float
    # MoMo penetration 0-1
    momo_penetration: float
    # Avg order value multiplier
    avg_order_value_multiplier: float


CITY_PROFILES: Dict[str, CityProfile] = {
    "accra": CityProfile(
        city_id="accra", name="Accra", region_code="GHA-GA",
        region_name="Greater Accra", latitude=5.6037, longitude=-0.1870,
        population=2200000, city_type="metropolitan",
        demand_weight=1.0, momo_penetration=0.85, avg_order_value_multiplier=1.2
    ),
    "tema": CityProfile(
        city_id="tema", name="Tema", region_code="GHA-GA",
        region_name="Greater Accra", latitude=5.6698, longitude=-0.0166,
        population=290000, city_type="urban",
        demand_weight=0.28, momo_penetration=0.80, avg_order_value_multiplier=1.1
    ),
    "kasoa": CityProfile(
        city_id="kasoa", name="Kasoa", region_code="GHA-GA",
        region_name="Greater Accra", latitude=5.5313, longitude=-0.4198,
        population=180000, city_type="urban",
        demand_weight=0.15, momo_penetration=0.72, avg_order_value_multiplier=0.9
    ),
    "kumasi": CityProfile(
        city_id="kumasi", name="Kumasi", region_code="GHA-AH",
        region_name="Ashanti", latitude=6.6885, longitude=-1.6244,
        population=900000, city_type="metropolitan",
        demand_weight=0.60, momo_penetration=0.78, avg_order_value_multiplier=1.0
    ),
    "obuasi": CityProfile(
        city_id="obuasi", name="Obuasi", region_code="GHA-AH",
        region_name="Ashanti", latitude=6.2023, longitude=-1.6617,
        population=90000, city_type="urban",
        demand_weight=0.08, momo_penetration=0.65, avg_order_value_multiplier=0.85
    ),
    "takoradi": CityProfile(
        city_id="takoradi", name="Takoradi", region_code="GHA-WE",
        region_name="Western", latitude=4.8845, longitude=-1.7554,
        population=200000, city_type="urban",
        demand_weight=0.18, momo_penetration=0.76, avg_order_value_multiplier=1.05
    ),
    "cape_coast": CityProfile(
        city_id="cape_coast", name="Cape Coast", region_code="GHA-CE",
        region_name="Central", latitude=5.1054, longitude=-1.2466,
        population=170000, city_type="urban",
        demand_weight=0.14, momo_penetration=0.70, avg_order_value_multiplier=0.92
    ),
    "tamale": CityProfile(
        city_id="tamale", name="Tamale", region_code="GHA-NR",
        region_name="Northern", latitude=9.4033, longitude=-0.8424,
        population=350000, city_type="urban",
        demand_weight=0.22, momo_penetration=0.62, avg_order_value_multiplier=0.78
    ),
    "koforidua": CityProfile(
        city_id="koforidua", name="Koforidua", region_code="GHA-EA",
        region_name="Eastern", latitude=6.0940, longitude=-0.2548,
        population=100000, city_type="urban",
        demand_weight=0.09, momo_penetration=0.68, avg_order_value_multiplier=0.88
    ),
    "tarkwa": CityProfile(
        city_id="tarkwa", name="Tarkwa", region_code="GHA-WE",
        region_name="Western", latitude=5.3099, longitude=-1.9864,
        population=80000, city_type="urban",
        demand_weight=0.07, momo_penetration=0.64, avg_order_value_multiplier=0.90
    ),
}

CITIES = list(CITY_PROFILES.keys())
CITY_DEMAND_WEIGHTS = [CITY_PROFILES[c].demand_weight for c in CITIES]


# =============================================================================
# TEMPORAL PATTERNS
# =============================================================================

# Hourly demand multipliers (0 = midnight)
# Source: real-world food delivery patterns in West African cities
HOURLY_DEMAND: Dict[int, float] = {
    0: 0.05, 1: 0.03, 2: 0.02, 3: 0.02, 4: 0.03,
    5: 0.05, 6: 0.12, 7: 0.25, 8: 0.35, 9: 0.45,
    10: 0.55, 11: 0.70, 12: 1.00,  # Lunch peak
    13: 0.90, 14: 0.65, 15: 0.55, 16: 0.60, 17: 0.80,
    18: 0.95, 19: 1.00, 20: 0.90,  # Dinner peak
    21: 0.70, 22: 0.45, 23: 0.20
}

# Day-of-week multipliers (0 = Monday)
DAILY_DEMAND: Dict[int, float] = {
    0: 0.85,  # Monday — slow start
    1: 0.90,  # Tuesday
    2: 0.95,  # Wednesday
    3: 1.00,  # Thursday
    4: 1.20,  # Friday — salary day effect
    5: 1.15,  # Saturday — market day
    6: 0.80,  # Sunday — church effect
}

# Monthly multipliers (1-12)
# Captures: Xmas/Easter peaks, Ramadan, school terms, harvest seasons
MONTHLY_DEMAND: Dict[int, float] = {
    1: 0.85,   # January — post-holiday slump
    2: 0.90,
    3: 0.95,   # Easter effect in March/April
    4: 1.05,
    5: 1.00,
    6: 0.92,   # School term start — lower discretionary spend
    7: 0.95,
    8: 0.98,
    9: 1.00,
    10: 1.02,
    11: 1.08,  # Pre-Christmas build
    12: 1.25,  # Christmas/Yuletide — highest spend month
}


# =============================================================================
# GHANA SPECIAL EVENT EFFECTS
# =============================================================================

@dataclass
class EventEffect:
    name: str
    demand_multiplier: float    # Order volume
    payment_multiplier: float   # Transaction volume
    description: str

# Key: (month, day) or (month, None) for full-month events
SPECIAL_EVENTS: Dict[Tuple, EventEffect] = {
    (12, 25): EventEffect("Christmas Day", 1.8, 2.2, "Highest order + payment day"),
    (12, 26): EventEffect("Boxing Day", 1.6, 1.8, "Continued Christmas spending"),
    (1, 1):   EventEffect("New Year Day", 1.4, 1.6, "New year celebrations"),
    (3, 6):   EventEffect("Independence Day", 1.3, 1.5, "National holiday"),
    (7, 1):   EventEffect("Republic Day", 1.2, 1.3, "National holiday"),
}

# Football match effect (major Ghana Black Stars games)
FOOTBALL_MATCH_DEMAND_MULTIPLIER = 1.35  # Pre-match food orders surge

# Election day effect (held every 4 years in December)
ELECTION_DAY_DEMAND_MULTIPLIER = 0.60  # People stay home, reduced deliveries

# Ramadan effect (month-long, varies by year)
RAMADAN_LUNCH_MULTIPLIER = 0.40   # Lunch orders drop significantly
RAMADAN_IFTAR_MULTIPLIER = 2.20   # Evening orders surge at iftar time

# Fuel price effect on delivery costs
# When fuel > 15 GHS/liter, operators feel it
FUEL_PRICE_BASELINE_GHS = 12.0  # 2022 baseline
FUEL_PRICE_DELIVERY_COST_ELASTICITY = 0.4  # 10% fuel rise → 4% cost rise


# =============================================================================
# MOBILE MONEY PATTERNS
# =============================================================================

# MoMo provider market shares by city type
MOMO_MARKET_SHARE: Dict[str, Dict[str, float]] = {
    "metropolitan": {
        "MTN_MOMO": 0.55,
        "TELECEL_CASH": 0.22,
        "AIRTELTIGO": 0.18,
        "ZEEPAY": 0.04,
        "OTHER_MOMO": 0.01,
    },
    "urban": {
        "MTN_MOMO": 0.58,
        "TELECEL_CASH": 0.20,
        "AIRTELTIGO": 0.17,
        "ZEEPAY": 0.03,
        "OTHER_MOMO": 0.02,
    },
    "peri-urban": {
        "MTN_MOMO": 0.65,
        "TELECEL_CASH": 0.18,
        "AIRTELTIGO": 0.14,
        "ZEEPAY": 0.02,
        "OTHER_MOMO": 0.01,
    },
    "rural": {
        "MTN_MOMO": 0.72,
        "TELECEL_CASH": 0.15,
        "AIRTELTIGO": 0.11,
        "ZEEPAY": 0.01,
        "OTHER_MOMO": 0.01,
    },
}

# MoMo transaction value distribution (GHS)
MOMO_TRANSACTION_VALUE_BY_TYPE: Dict[str, Dict[str, float]] = {
    "food_payment": {"mean": 45.0, "std": 28.0, "min": 10.0, "max": 500.0},
    "p2p_transfer": {"mean": 120.0, "std": 85.0, "min": 5.0, "max": 5000.0},
    "bill_payment": {"mean": 85.0, "std": 60.0, "min": 10.0, "max": 2000.0},
    "merchant_payment": {"mean": 65.0, "std": 50.0, "min": 5.0, "max": 3000.0},
    "airtime_topup": {"mean": 10.0, "std": 7.0, "min": 1.0, "max": 100.0},
    "cash_out": {"mean": 200.0, "std": 150.0, "min": 20.0, "max": 10000.0},
}

# Salary period effect: transactions spike in last week of month
SALARY_PERIOD_DAYS = [25, 26, 27, 28, 29, 30, 31]  # day of month
SALARY_PERIOD_MULTIPLIER = 1.6


# =============================================================================
# FOOD CATEGORIES AND MERCHANT TYPES
# =============================================================================

FOOD_CATEGORIES = [
    "Ghanaian Traditional", "Fast Food", "Pizza & Pasta",
    "Chinese", "Lebanese", "Grills & BBQ",
    "Seafood", "Pastries & Bakery", "Drinks & Smoothies",
    "West African Fusion", "Indian", "Healthy & Salads",
]

# Category demand weights
FOOD_CATEGORY_WEIGHTS = [
    0.30, 0.20, 0.10, 0.08, 0.06, 0.08,
    0.05, 0.05, 0.03, 0.02, 0.02, 0.01,
]

# Price ranges per category (GHS)
FOOD_PRICE_RANGES: Dict[str, Tuple[float, float]] = {
    "Ghanaian Traditional":  (15.0, 80.0),
    "Fast Food":             (20.0, 90.0),
    "Pizza & Pasta":         (40.0, 200.0),
    "Chinese":               (45.0, 250.0),
    "Lebanese":              (50.0, 280.0),
    "Grills & BBQ":          (60.0, 350.0),
    "Seafood":               (70.0, 500.0),
    "Pastries & Bakery":     (10.0, 60.0),
    "Drinks & Smoothies":    (8.0, 45.0),
    "West African Fusion":   (55.0, 300.0),
    "Indian":                (50.0, 280.0),
    "Healthy & Salads":      (35.0, 150.0),
}

# Discount/promo types
PROMO_TYPES = [
    "FIRST_ORDER_50PCT",
    "FREE_DELIVERY",
    "BUY_ONE_GET_ONE",
    "LOYALTY_POINTS_2X",
    "WEEKEND_20PCT",
    "MOMO_CASHBACK",
    "REFERRAL_BONUS",
    "FLASH_SALE_30PCT",
]


# =============================================================================
# CUSTOMER SEGMENTS
# =============================================================================

class CustomerSegment(Enum):
    VIP = "vip"              # Top 5%, high LTV, low churn risk
    LOYAL = "loyal"          # Regular 2-3x/week users
    OCCASIONAL = "occasional" # 2-4x/month
    AT_RISK = "at_risk"      # Was loyal, activity declining
    CHURNED = "churned"      # No activity > 30 days
    NEW = "new"              # First 30 days

CUSTOMER_SEGMENT_DISTRIBUTION = {
    CustomerSegment.VIP: 0.05,
    CustomerSegment.LOYAL: 0.20,
    CustomerSegment.OCCASIONAL: 0.35,
    CustomerSegment.AT_RISK: 0.15,
    CustomerSegment.CHURNED: 0.20,
    CustomerSegment.NEW: 0.05,
}

# Orders per month by segment
SEGMENT_ORDER_FREQUENCY = {
    CustomerSegment.VIP: (12, 30),       # 12-30 orders/month
    CustomerSegment.LOYAL: (6, 14),
    CustomerSegment.OCCASIONAL: (1, 5),
    CustomerSegment.AT_RISK: (0, 2),
    CustomerSegment.CHURNED: (0, 0),
    CustomerSegment.NEW: (1, 8),
}

# Average order value multiplier by segment
SEGMENT_ORDER_VALUE_MULTIPLIER = {
    CustomerSegment.VIP: 1.8,
    CustomerSegment.LOYAL: 1.2,
    CustomerSegment.OCCASIONAL: 1.0,
    CustomerSegment.AT_RISK: 0.9,
    CustomerSegment.CHURNED: 0.0,
    CustomerSegment.NEW: 1.1,
}


# =============================================================================
# WEATHER PATTERNS (Ghana climate zones)
# =============================================================================

# Monthly rainfall probability by zone
RAINFALL_PROBABILITY: Dict[str, Dict[int, float]] = {
    "coastal": {   # Accra, Cape Coast, Takoradi
        1: 0.10, 2: 0.12, 3: 0.20, 4: 0.35, 5: 0.55, 6: 0.70,
        7: 0.45, 8: 0.40, 9: 0.50, 10: 0.60, 11: 0.35, 12: 0.15
    },
    "inland": {    # Kumasi, Koforidua
        1: 0.08, 2: 0.12, 3: 0.22, 4: 0.40, 5: 0.65, 6: 0.75,
        7: 0.70, 8: 0.65, 9: 0.70, 10: 0.65, 11: 0.40, 12: 0.12
    },
    "northern": {  # Tamale, Bolgatanga
        1: 0.02, 2: 0.02, 3: 0.05, 4: 0.15, 5: 0.35, 6: 0.55,
        7: 0.75, 8: 0.80, 9: 0.70, 10: 0.40, 11: 0.08, 12: 0.02
    }
}

# Heavy rain effect on food delivery demand
# Counterintuitive: heavy rain INCREASES delivery orders
# (people don't want to go out to get food)
RAINFALL_DEMAND_EFFECT: Dict[str, float] = {
    "none": 1.0,
    "light": 1.15,
    "moderate": 1.35,
    "heavy": 1.55,
    "severe": 0.80,  # Severe flooding → logistics breakdown
}

# Rain effect on delivery time (minutes added)
RAINFALL_DELAY_MINUTES: Dict[str, float] = {
    "none": 0, "light": 3, "moderate": 8, "heavy": 20, "severe": 45
}


# =============================================================================
# DATA QUALITY ISSUES (for realistic simulation)
# =============================================================================

# Probability that a generated record has each issue
DATA_QUALITY_ISSUE_RATES = {
    "null_phone": 0.002,       # 0.2% of records
    "null_address": 0.005,
    "duplicate_event": 0.008,   # 0.8% duplicate events (Kafka at-least-once)
    "late_arrival_seconds": {  # How late late-arriving events are
        "1min": 0.85,
        "5min": 0.10,
        "30min": 0.04,
        "1hr+": 0.01,
    },
    "schema_drift_probability": 0.001,  # 0.1% chance of field added/removed
    "invalid_coordinates": 0.003,
    "negative_amount": 0.001,  # Rare but happens with refund bugs
    "future_timestamp": 0.002,  # Clock skew on mobile devices
}
