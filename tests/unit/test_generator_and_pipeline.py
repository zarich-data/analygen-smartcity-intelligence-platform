"""
Analygen SmartCity Intelligence Platform
========================================
Unit Tests — Data Generator & Pipeline Logic
----------------------------------------------
Tests for:
- Event schema validation (Pydantic)
- Order generator behavioral correctness
- Kafka producer contract enforcement
- Spark transform functions
- dbt model SQL logic (via DuckDB in-process)

Design note: ALL tests are offline (no Docker, no Kafka, no Spark cluster).
This enables fast CI — the full suite should run in < 60 seconds.
Integration tests (in tests/integration/) require the full stack.

Testing philosophy at Staff level:
- Unit tests prove the LOGIC is correct
- Integration tests prove the SYSTEM works together
- Data tests (dbt) prove the DATA meets contracts
- Don't mock what you can test in-process (use DuckDB instead of mocking SQL)
"""

import pytest
from datetime import datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock, patch
import json
import sys
import os

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


# =============================================================================
# FIXTURES
# =============================================================================

@pytest.fixture(scope="session")
def small_generator():
    """
    Generator initialized with a small entity pool for fast tests.
    session-scoped: initialized once per test session (not per test).
    """
    from data_generator.events.order_generator import OrderEventGenerator
    gen = OrderEventGenerator(seed=42)
    gen.initialize(n_customers=100, n_merchants=50, n_riders=20)
    return gen


@pytest.fixture
def sample_order_event(small_generator):
    """
    A valid order event at a fixed timestamp.

    Note: generate_order_event() is intentionally probabilistic — it returns
    None on ticks where no order is simulated (see its docstring). Since the
    underlying random state is shared and session-scoped across tests, a
    single call is not guaranteed to produce an event. We retry a bounded
    number of times rather than asserting on one non-deterministic draw.
    """
    from data_generator.core.schemas import RainfallIntensity, OrderStatus

    for _ in range(50):
        event = small_generator.generate_order_event(
            event_timestamp=datetime(2024, 6, 15, 12, 30, 0),  # Saturday lunch
            order_status=OrderStatus.DELIVERED,
            weather=RainfallIntensity.NONE,
            inject_quality_issues=False,
        )
        if event is not None:
            return event

    pytest.fail("generate_order_event() returned None 50 times in a row — demand logic may be broken")


@pytest.fixture
def sample_valid_order_dict():
    """Minimal valid order dict for schema tests."""
    return {
        "event_id": "evt_abc12345",
        "event_type": "order",
        "event_timestamp": datetime(2024, 1, 15, 12, 0, 0).isoformat(),
        "schema_version": "1.0.0",
        "source_system": "mobile_app",
        "order_id": "ord_def789012",
        "customer_id": "cust_abc12345",
        "merchant_id": "merch_xyz67890",
        "order_status": "delivered",
        "pickup_location": {"latitude": 5.6037, "longitude": -0.1870},
        "delivery_location": {"latitude": 5.6100, "longitude": -0.1850},
        "city": "accra",
        "region_code": "GHA-GA",
        "subtotal_ghs": "45.00",
        "delivery_fee_ghs": "12.00",
        "discount_ghs": "0.00",
        "total_amount_ghs": "57.00",
        "items": [{
            "item_id": "item_001",
            "item_name": "Jollof Rice + Chicken",
            "category": "Ghanaian Traditional",
            "quantity": 1,
            "unit_price_ghs": "45.00",
            "total_price_ghs": "45.00",
            "merchant_id": "merch_xyz67890",
        }],
        "item_count": 1,
    }


# =============================================================================
# SCHEMA VALIDATION TESTS
# =============================================================================

class TestOrderEventSchema:
    """Tests for Pydantic event schema validation."""

    def test_valid_order_event_passes_validation(self, sample_valid_order_dict):
        from data_generator.core.schemas import OrderEvent
        event = OrderEvent(**sample_valid_order_dict)
        assert event.order_id == "ord_def789012"
        assert event.city == "accra"

    def test_missing_required_field_raises_validation_error(self, sample_valid_order_dict):
        from pydantic import ValidationError
        from data_generator.core.schemas import OrderEvent

        del sample_valid_order_dict["customer_id"]
        with pytest.raises(ValidationError) as exc_info:
            OrderEvent(**sample_valid_order_dict)
        assert "customer_id" in str(exc_info.value)

    def test_negative_total_amount_raises_validation_error(self, sample_valid_order_dict):
        from pydantic import ValidationError
        from data_generator.core.schemas import OrderEvent

        sample_valid_order_dict["total_amount_ghs"] = "-10.00"
        with pytest.raises(ValidationError):
            OrderEvent(**sample_valid_order_dict)

    def test_invalid_coordinates_raises_validation_error(self, sample_valid_order_dict):
        from pydantic import ValidationError
        from data_generator.core.schemas import OrderEvent

        sample_valid_order_dict["pickup_location"]["latitude"] = 999.0  # Invalid
        with pytest.raises(ValidationError):
            OrderEvent(**sample_valid_order_dict)

    def test_invalid_order_status_raises_validation_error(self, sample_valid_order_dict):
        from pydantic import ValidationError
        from data_generator.core.schemas import OrderEvent

        sample_valid_order_dict["order_status"] = "INVALID_STATUS"
        with pytest.raises(ValidationError):
            OrderEvent(**sample_valid_order_dict)

    def test_event_id_auto_generated_if_not_provided(self, sample_valid_order_dict):
        from data_generator.core.schemas import OrderEvent

        sample_valid_order_dict.pop("event_id", None)
        # Pydantic default_factory should generate UUID
        event = OrderEvent(**{k: v for k, v in sample_valid_order_dict.items() if k != "event_id"})
        assert event.event_id is not None
        assert len(event.event_id) > 0

    def test_total_amount_validation_catches_wrong_total(self, sample_valid_order_dict):
        """
        Our custom validator checks subtotal + delivery_fee - discount = total.
        A mismatch should raise an error.
        """
        from pydantic import ValidationError
        from data_generator.core.schemas import OrderEvent

        sample_valid_order_dict["subtotal_ghs"] = "45.00"
        sample_valid_order_dict["delivery_fee_ghs"] = "12.00"
        sample_valid_order_dict["total_amount_ghs"] = "100.00"  # Wrong!

        with pytest.raises(ValidationError) as exc_info:
            OrderEvent(**sample_valid_order_dict)
        assert "total_amount_ghs" in str(exc_info.value)


# =============================================================================
# GENERATOR TESTS
# =============================================================================

class TestOrderEventGenerator:
    """Tests for the order event generator behavioral logic."""

    def test_generator_requires_initialization(self):
        from data_generator.events.order_generator import OrderEventGenerator

        gen = OrderEventGenerator()
        with pytest.raises(RuntimeError, match="initialize"):
            gen.generate_order_event(event_timestamp=datetime.utcnow())

    def test_generated_event_has_valid_schema(self, sample_order_event):
        """Every generated event must pass Pydantic schema validation."""
        assert sample_order_event is not None
        assert sample_order_event.order_id.startswith("ord_")
        assert sample_order_event.customer_id.startswith("cust_")
        assert sample_order_event.merchant_id.startswith("merch_")

    def test_generated_event_amounts_are_consistent(self, sample_order_event):
        """subtotal + delivery_fee - discount should equal total (within 2 pesewa)."""
        if sample_order_event is None:
            pytest.skip("No event generated — demand too low at this time")

        expected = (
            sample_order_event.subtotal_ghs
            + sample_order_event.delivery_fee_ghs
            - sample_order_event.discount_ghs
        )
        assert abs(float(sample_order_event.total_amount_ghs) - float(expected)) <= 0.02

    def test_generated_event_city_is_valid_ghana_city(self, sample_order_event):
        if sample_order_event is None:
            pytest.skip("No event generated")

        from data_generator.profiles.ghana_profiles import CITIES
        assert sample_order_event.city in CITIES

    def test_generated_event_region_code_is_valid(self, sample_order_event):
        if sample_order_event is None:
            pytest.skip("No event generated")

        valid_regions = [
            "GHA-GA", "GHA-AH", "GHA-WE", "GHA-CE", "GHA-EA",
            "GHA-NR", "GHA-VO", "GHA-BA", "GHA-UP", "GHA-UW"
        ]
        assert sample_order_event.region_code in valid_regions

    def test_demand_multiplier_is_highest_at_lunch(self):
        """Friday lunch in Accra should have the highest demand multiplier."""
        from data_generator.events.order_generator import calculate_demand_multiplier
        from data_generator.core.schemas import RainfallIntensity

        lunch_friday = datetime(2024, 1, 12, 12, 0, 0)   # Friday noon
        midnight_monday = datetime(2024, 1, 8, 1, 0, 0)  # Monday 1 AM

        lunch_demand = calculate_demand_multiplier(lunch_friday, "accra", RainfallIntensity.NONE)
        midnight_demand = calculate_demand_multiplier(midnight_monday, "accra", RainfallIntensity.NONE)

        assert lunch_demand > midnight_demand * 5, (
            f"Lunch demand ({lunch_demand:.2f}) should be much higher than "
            f"midnight demand ({midnight_demand:.2f})"
        )

    def test_heavy_rain_increases_demand(self):
        """Heavy rain should increase food delivery demand (people stay home)."""
        from data_generator.events.order_generator import calculate_demand_multiplier
        from data_generator.core.schemas import RainfallIntensity

        ts = datetime(2024, 6, 15, 19, 0, 0)  # Saturday dinner time
        dry_demand = calculate_demand_multiplier(ts, "accra", RainfallIntensity.NONE)
        heavy_rain_demand = calculate_demand_multiplier(ts, "accra", RainfallIntensity.HEAVY)

        assert heavy_rain_demand > dry_demand, (
            "Heavy rain should increase delivery demand"
        )

    def test_accra_has_higher_demand_than_tamale(self):
        """Greater Accra should always have more orders than Northern region."""
        from data_generator.events.order_generator import calculate_demand_multiplier
        from data_generator.core.schemas import RainfallIntensity

        ts = datetime(2024, 6, 15, 12, 0, 0)  # Same time

        accra_demand = calculate_demand_multiplier(ts, "accra", RainfallIntensity.NONE)
        tamale_demand = calculate_demand_multiplier(ts, "tamale", RainfallIntensity.NONE)

        assert accra_demand > tamale_demand, (
            f"Accra ({accra_demand:.2f}) should exceed Tamale ({tamale_demand:.2f})"
        )

    def test_december_has_highest_monthly_demand(self):
        """Christmas month should have peak demand."""
        from data_generator.profiles.ghana_profiles import MONTHLY_DEMAND

        max_month = max(MONTHLY_DEMAND, key=MONTHLY_DEMAND.get)
        assert max_month == 12, f"December should be peak demand month, got month {max_month}"

    def test_friday_salary_effect_is_higher_than_monday(self):
        """Friday (salary day) should have higher demand than Monday."""
        from data_generator.profiles.ghana_profiles import DAILY_DEMAND
        assert DAILY_DEMAND[4] > DAILY_DEMAND[0], "Friday should exceed Monday"

    def test_batch_generator_produces_events_in_date_range(self, small_generator):
        """Batch generator should only produce events in the requested range."""
        start = datetime(2024, 1, 1)
        end = datetime(2024, 1, 3)

        events = list(small_generator.generate_batch(
            start_date=start,
            end_date=end,
            events_per_day=100,
        ))

        assert len(events) > 0, "Should generate some events"
        for event in events:
            assert start.date() <= event.event_timestamp.date() <= end.date(), (
                f"Event timestamp {event.event_timestamp} outside range {start}-{end}"
            )

    def test_items_count_matches_item_list_length(self, small_generator):
        """item_count field should equal len(items)."""
        from data_generator.core.schemas import OrderStatus, RainfallIntensity

        event = small_generator.generate_order_event(
            event_timestamp=datetime(2024, 6, 15, 12, 30, 0),
            order_status=OrderStatus.DELIVERED,
            weather=RainfallIntensity.NONE,
            inject_quality_issues=False,
        )
        if event:
            assert event.item_count == len(event.items)


# =============================================================================
# KAFKA PRODUCER TESTS
# =============================================================================

class TestKafkaProducer:
    """Tests for Kafka producer with mock backend."""

    def test_producer_uses_mock_when_confluent_unavailable(self):
        from kafka.producers.order_producer import AnalygenKafkaProducer
        producer = AnalygenKafkaProducer(bootstrap_servers="localhost:9092")
        # Should initialize without raising (falls back to mock)
        assert producer is not None

    def test_valid_event_is_sent_successfully(self, sample_valid_order_dict):
        from kafka.producers.order_producer import AnalygenKafkaProducer
        producer = AnalygenKafkaProducer()

        success = producer.send_event(
            topic="orders.v1.ghana",
            event=sample_valid_order_dict,
            key=sample_valid_order_dict["order_id"],
            validate_schema=True,
        )
        assert success is True

    def test_event_missing_required_field_goes_to_dlq(self):
        from kafka.producers.order_producer import AnalygenKafkaProducer
        producer = AnalygenKafkaProducer()

        bad_event = {"order_id": "ord_test"}  # Missing required fields

        success = producer.send_event(
            topic="orders.v1.ghana",
            event=bad_event,
            validate_schema=True,
        )
        assert success is False
        assert producer.dlq_handler.failed_count > 0

    def test_batch_send_returns_statistics(self, sample_valid_order_dict):
        from kafka.producers.order_producer import AnalygenKafkaProducer
        producer = AnalygenKafkaProducer()

        events = [sample_valid_order_dict.copy() for _ in range(5)]
        stats = producer.send_batch("orders.v1.ghana", events)

        assert "sent" in stats
        assert "failed" in stats
        assert stats["sent"] + stats["failed"] == 5


# =============================================================================
# SPARK TRANSFORM TESTS (using DuckDB for offline testing)
# =============================================================================

class TestSparkTransformLogic:
    """
    Test the transformation logic without a running Spark cluster.
    We use DuckDB to validate SQL logic — same correctness, zero infrastructure.

    This is a Staff-level testing pattern: testing business logic
    in-process rather than requiring a full stack.
    """

    @pytest.fixture
    def duckdb_conn(self):
        import duckdb
        con = duckdb.connect()

        # Create a test Bronze table
        con.execute("""
            CREATE TABLE bronze_orders AS SELECT * FROM (VALUES
                ('evt_001', 'ord_001', 'cust_001', 'merch_001', 'UNASSIGNED',
                 'DELIVERED', 'accra', 'GHA-GA', 45.00, 12.00, 0.00, 57.00,
                 NULL, 2, 30, 35, '2024-01-15 12:30:00', '2024-01-15 12:00:00',
                 '2024-01-15 12:05:00', '2024-01-15 12:20:00', '2024-01-15 12:35:00',
                 FALSE, 'none', 'mobile_app', 'mobile_app', '1.0.0', '2024-01-15 13:00:00'),
                ('evt_002', 'ord_002', 'cust_002', 'merch_002', NULL,
                 'CANCELLED', 'kumasi', 'GHA-AH', 80.00, 10.00, 5.00, 85.00,
                 NULL, 3, 25, NULL, '2024-01-15 19:00:00', '2024-01-15 18:55:00',
                 NULL, NULL, NULL,
                 TRUE, 'moderate', 'web', 'web', '1.0.0', '2024-01-15 19:10:00'),
                -- Duplicate event (same event_id)
                ('evt_001', 'ord_001', 'cust_001', 'merch_001', 'UNASSIGNED',
                 'DELIVERED', 'accra', 'GHA-GA', 45.00, 12.00, 0.00, 57.00,
                 NULL, 2, 30, 35, '2024-01-15 12:30:00', '2024-01-15 12:00:00',
                 '2024-01-15 12:05:00', '2024-01-15 12:20:00', '2024-01-15 12:35:00',
                 FALSE, 'none', 'mobile_app', 'mobile_app', '1.0.0', '2024-01-15 14:00:00')
            ) AS t(
                event_id, order_id, customer_id, merchant_id, rider_id,
                order_status, city, region_code, subtotal_ghs, delivery_fee_ghs,
                discount_ghs, total_amount_ghs, promo_code, item_count,
                estimated_delivery_minutes, actual_delivery_minutes,
                event_timestamp, placed_at, confirmed_at, picked_up_at, delivered_at,
                is_first_order, weather_condition, platform, source_system,
                schema_version, ingestion_timestamp
            )
        """)
        return con

    def test_deduplication_removes_duplicate_event_ids(self, duckdb_conn):
        """After dedup, each event_id should appear exactly once."""
        result = duckdb_conn.execute("""
            WITH ranked AS (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY event_id
                        ORDER BY ingestion_timestamp DESC
                    ) AS row_num
                FROM bronze_orders
            )
            SELECT COUNT(*) FROM ranked WHERE row_num = 1
        """).fetchone()[0]

        # 3 raw rows, 1 duplicate → 2 unique events
        assert result == 2

    def test_deduplication_keeps_latest_ingestion(self, duckdb_conn):
        """When deduplicating, we keep the record with the latest ingestion_timestamp."""
        result = duckdb_conn.execute("""
            WITH ranked AS (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY event_id
                        ORDER BY ingestion_timestamp DESC
                    ) AS row_num
                FROM bronze_orders
            )
            SELECT ingestion_timestamp FROM ranked
            WHERE row_num = 1 AND event_id = 'evt_001'
        """).fetchone()[0]

        # Should keep '2024-01-15 14:00:00' (latest), not '2024-01-15 13:00:00'
        assert "14:00" in str(result)

    def test_delivery_performance_classification(self, duckdb_conn):
        """On-time vs late classification should be correct."""
        result = duckdb_conn.execute("""
            SELECT
                order_id,
                CASE
                    WHEN actual_delivery_minutes IS NULL THEN 'unknown'
                    WHEN actual_delivery_minutes <= estimated_delivery_minutes * 1.05 THEN 'on_time'
                    ELSE 'late'
                END AS delivery_tier
            FROM bronze_orders
            WHERE event_id = 'evt_001'
        """).fetchone()

        order_id, delivery_tier = result
        # 35 actual vs 30 estimated → 35/30 = 1.17 → > 1.05 → late
        assert delivery_tier == "late"

    def test_cancelled_order_has_no_delivery_time(self, duckdb_conn):
        """Cancelled orders should not have actual_delivery_minutes."""
        result = duckdb_conn.execute("""
            SELECT actual_delivery_minutes
            FROM bronze_orders
            WHERE order_id = 'ord_002'
        """).fetchone()[0]

        assert result is None

    def test_is_revenue_generating_only_for_delivered(self, duckdb_conn):
        """Only DELIVERED orders contribute to revenue."""
        result = duckdb_conn.execute("""
            SELECT
                order_id,
                order_status,
                CASE WHEN order_status = 'DELIVERED' THEN TRUE ELSE FALSE END AS is_revenue
            FROM (
                SELECT DISTINCT ON (event_id) * FROM bronze_orders ORDER BY event_id, ingestion_timestamp DESC
            )
        """).fetchall()

        for row in result:
            order_id, status, is_revenue = row
            if status == "DELIVERED":
                assert is_revenue is True
            else:
                assert is_revenue is False

    def test_total_amount_formula(self, duckdb_conn):
        """total = subtotal + delivery_fee - discount (within 2 pesewa)."""
        result = duckdb_conn.execute("""
            SELECT
                order_id,
                subtotal_ghs + delivery_fee_ghs - discount_ghs AS computed_total,
                total_amount_ghs
            FROM bronze_orders
        """).fetchall()

        for row in result:
            order_id, computed, actual = row
            assert abs(float(computed) - float(actual)) <= 0.02, (
                f"Order {order_id}: computed {computed} != actual {actual}"
            )


# =============================================================================
# GHANA PROFILE TESTS
# =============================================================================

class TestGhanaProfiles:
    """Validate that behavioral profile constants make business sense."""

    def test_all_demand_weights_sum_to_reasonable_value(self):
        from data_generator.profiles.ghana_profiles import CITY_DEMAND_WEIGHTS
        total = sum(CITY_DEMAND_WEIGHTS)
        # Accra = 1.0, others are fractions. Total should be > 1 and < 10
        assert 1.0 < total < 10.0

    def test_momo_provider_shares_sum_to_100_pct(self):
        from data_generator.profiles.ghana_profiles import MOMO_MARKET_SHARE
        for city_type, shares in MOMO_MARKET_SHARE.items():
            total = sum(shares.values())
            assert abs(total - 1.0) < 0.001, (
                f"MoMo shares for {city_type} sum to {total}, expected 1.0"
            )

    def test_hourly_demand_peaks_at_lunch_and_dinner(self):
        from data_generator.profiles.ghana_profiles import HOURLY_DEMAND
        # Lunch peak: noon
        # Dinner peak: 7pm or 8pm
        assert HOURLY_DEMAND[12] >= max(HOURLY_DEMAND[h] for h in range(0, 11))
        assert HOURLY_DEMAND[19] >= max(HOURLY_DEMAND[h] for h in range(21, 24))

    def test_food_category_weights_sum_to_1(self):
        from data_generator.profiles.ghana_profiles import FOOD_CATEGORY_WEIGHTS
        assert abs(sum(FOOD_CATEGORY_WEIGHTS) - 1.0) < 0.001

    def test_all_food_categories_have_price_ranges(self):
        from data_generator.profiles.ghana_profiles import FOOD_CATEGORIES, FOOD_PRICE_RANGES
        for cat in FOOD_CATEGORIES:
            assert cat in FOOD_PRICE_RANGES, f"Category '{cat}' missing price range"
            min_p, max_p = FOOD_PRICE_RANGES[cat]
            assert min_p > 0, f"Min price for {cat} should be positive"
            assert max_p > min_p, f"Max price should exceed min for {cat}"

    def test_customer_segment_distribution_sums_to_1(self):
        from data_generator.profiles.ghana_profiles import CUSTOMER_SEGMENT_DISTRIBUTION
        total = sum(CUSTOMER_SEGMENT_DISTRIBUTION.values())
        assert abs(total - 1.0) < 0.001


# =============================================================================
# TEST RUNNER CONFIGURATION
# =============================================================================

if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short", "-q"])
