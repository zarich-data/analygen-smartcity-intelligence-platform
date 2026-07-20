"""
Analygen SmartCity Intelligence Platform
========================================
Great Expectations — Orders Quality Suite
------------------------------------------
Defines expectations for the Silver orders dataset.

Design philosophy:
- Bronze: "Did we receive the data?" (volume + freshness only)
- Silver: "Is the data correct?" (this suite — full schema + value checks)
- Gold: "Does the data make business sense?" (anomaly detection on aggregates)

Three types of checks here:
1. HARD failures: fail the pipeline (uniqueness, not-null on PKs)
2. SOFT warnings: alert but don't block (value range anomalies)
3. STATISTICAL checks: flag distribution shifts (data drift detection)

Interview point: Great Expectations vs dbt tests — why both?
- dbt tests: Fast, SQL-native, run in the warehouse on every model build
- GE expectations: More expressive statistical checks, visual Data Docs,
  native checkpoint/alerting system, works on raw files before SQL models
- In production: dbt tests catch structural issues; GE catches statistical drift
"""

import great_expectations as gx
from great_expectations.checkpoint import Checkpoint
import logging

logger = logging.getLogger(__name__)


def build_orders_expectation_suite(context: gx.DataContext) -> str:
    """
    Build the expectation suite for Silver orders data.
    Returns the suite name.
    """
    suite_name = "silver.orders.quality_suite"

    suite = context.add_expectation_suite(
        expectation_suite_name=suite_name,
        overwrite_existing=True,
    )

    # =========================================================================
    # SCHEMA CHECKS
    # =========================================================================

    # Required columns must exist
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_table_columns_to_match_ordered_list",
        kwargs={
            "column_list": [
                "event_id", "order_id", "customer_id", "merchant_id",
                "rider_id", "order_status", "city", "region_code",
                "subtotal_ghs", "delivery_fee_ghs", "discount_ghs",
                "total_amount_ghs", "item_count", "order_date",
                "event_timestamp", "ingestion_timestamp",
            ],
            "result_format": "COMPLETE",
        },
        meta={
            "profiler_details": "Hard requirement — schema change breaks downstream models",
            "severity": "error"
        }
    ))

    # =========================================================================
    # UNIQUENESS CHECKS
    # =========================================================================

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_unique",
        kwargs={"column": "event_id"},
        meta={
            "description": "Each Kafka event must have a unique ID after deduplication",
            "severity": "error"
        }
    ))

    # =========================================================================
    # NOT NULL CHECKS — HARD FAILURES
    # =========================================================================

    hard_not_null_columns = [
        "event_id", "order_id", "customer_id", "merchant_id",
        "order_status", "city", "region_code", "total_amount_ghs",
        "order_date", "event_timestamp"
    ]

    for col in hard_not_null_columns:
        suite.add_expectation(gx.core.ExpectationConfiguration(
            expectation_type="expect_column_values_to_not_be_null",
            kwargs={
                "column": col,
                "mostly": 1.0,  # 100% — no nulls allowed
            },
            meta={"severity": "error"}
        ))

    # Soft not-null — some nulls acceptable (rider not yet assigned)
    soft_not_null_columns = {
        "rider_id": 0.85,           # 85% should have rider assigned
        "actual_delivery_minutes": 0.80,  # Cancelled orders won't have this
        "delivered_at": 0.80,
    }

    for col, mostly in soft_not_null_columns.items():
        suite.add_expectation(gx.core.ExpectationConfiguration(
            expectation_type="expect_column_values_to_not_be_null",
            kwargs={"column": col, "mostly": mostly},
            meta={"severity": "warn"}
        ))

    # =========================================================================
    # VALUE RANGE CHECKS
    # =========================================================================

    # Financial amounts
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={
            "column": "total_amount_ghs",
            "min_value": 5.0,
            "max_value": 50000.0,
            "mostly": 0.999,  # 0.1% tolerance for legitimate edge cases
        },
        meta={
            "description": "Orders should be between 5 GHS and 50,000 GHS",
            "severity": "warn",
            "business_note": "Corporate catering orders can be legitimately large"
        }
    ))

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={
            "column": "delivery_fee_ghs",
            "min_value": 0.0,
            "max_value": 200.0,
            "mostly": 0.999,
        },
        meta={"severity": "warn"}
    ))

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={
            "column": "item_count",
            "min_value": 1,
            "max_value": 50,
            "mostly": 0.999,
        },
        meta={"severity": "warn"}
    ))

    # Delivery time sanity
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_between",
        kwargs={
            "column": "actual_delivery_minutes",
            "min_value": 5,
            "max_value": 240,  # 4 hours max before something is clearly wrong
            "mostly": 0.995,
        },
        meta={"severity": "warn"}
    ))

    # =========================================================================
    # CATEGORICAL CHECKS
    # =========================================================================

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={
            "column": "order_status",
            "value_set": [
                "PLACED", "CONFIRMED", "PREPARING", "PICKED_UP",
                "IN_TRANSIT", "DELIVERED", "CANCELLED", "REFUNDED"
            ],
            "mostly": 1.0,
        },
        meta={"severity": "error"}
    ))

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_in_set",
        kwargs={
            "column": "region_code",
            "value_set": [
                "GHA-GA", "GHA-AH", "GHA-WE", "GHA-CE", "GHA-EA",
                "GHA-NR", "GHA-VO", "GHA-BA", "GHA-UP", "GHA-UW"
            ],
            "mostly": 0.999,
        },
        meta={"severity": "error"}
    ))

    # =========================================================================
    # FRESHNESS CHECKS
    # =========================================================================

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_max_to_be_between",
        kwargs={
            "column": "event_timestamp",
            # Max timestamp should be within last 25 hours (daily batch)
            # In practice: parameterize this with current date
            "min_value": "2022-01-01",  # Sanity floor
            "max_value": None,           # No upper bound
        },
        meta={
            "description": "Freshness check — data should not be stale",
            "severity": "warn"
        }
    ))

    # =========================================================================
    # VOLUME / STATISTICAL CHECKS
    # =========================================================================

    # Row count should be within expected range for a daily batch
    # In production: parameterize min/max based on day of week
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_table_row_count_to_be_between",
        kwargs={
            "min_value": 1000,      # At least 1K orders on any day
            "max_value": 5000000,   # Not more than 5M (catch runaway generators)
        },
        meta={
            "severity": "warn",
            "note": "Weekends and holidays will have different volumes"
        }
    ))

    # Distribution check: Greater Accra should always be the largest city
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_most_common_value_to_be_in_set",
        kwargs={
            "column": "city",
            "value_set": ["accra"],  # Accra should always be mode
            "ties_okay": False,
        },
        meta={
            "description": "Accra should be the highest-volume city",
            "severity": "warn"
        }
    ))

    # Completion rate should be in a healthy range
    # This is a derived check using a custom SQL expectation
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_mean_to_be_between",
        kwargs={
            "column": "is_revenue_generating",  # Boolean → 0/1 → mean = completion rate
            "min_value": 0.70,  # At least 70% completion rate
            "max_value": 0.98,  # If it's >98%, something is suspicious
        },
        meta={
            "description": "Sanity check on order completion rate",
            "severity": "warn",
            "business_context": "Healthy completion rate is 80-95%"
        }
    ))

    # =========================================================================
    # REFERENTIAL INTEGRITY
    # =========================================================================

    # IDs should match expected format patterns
    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_match_regex",
        kwargs={
            "column": "customer_id",
            "regex": r"^cust_[a-f0-9]{8}$",
            "mostly": 0.999,
        },
        meta={"severity": "warn", "note": "Catches malformed IDs from bad producers"}
    ))

    suite.add_expectation(gx.core.ExpectationConfiguration(
        expectation_type="expect_column_values_to_match_regex",
        kwargs={
            "column": "order_id",
            "regex": r"^ord_[a-f0-9]{10}$",
            "mostly": 0.999,
        },
        meta={"severity": "warn"}
    ))

    context.save_expectation_suite(suite)
    logger.info(f"Expectation suite '{suite_name}' saved with {len(suite.expectations)} expectations")
    return suite_name


def build_and_run_checkpoint(
    context: gx.DataContext,
    suite_name: str,
    data_asset_name: str = "silver_orders",
) -> dict:
    """
    Build and run a GE checkpoint against the Silver orders dataset.
    Returns the validation result summary.

    Checkpoints are the GE equivalent of a pipeline quality gate.
    They tie: data source + expectation suite + action list together.
    """
    checkpoint_name = f"{data_asset_name}_checkpoint"

    # Action list: what to do with validation results
    # In production: add SlackNotificationAction, PagerDutyAction
    action_list = [
        {
            "name": "store_validation_result",
            "action": {"class_name": "StoreValidationResultAction"},
        },
        {
            "name": "update_data_docs",
            "action": {"class_name": "UpdateDataDocsAction"},
        },
        {
            "name": "store_evaluation_params",
            "action": {"class_name": "StoreEvaluationParametersAction"},
        },
    ]

    checkpoint_config = {
        "name": checkpoint_name,
        "config_version": 1.0,
        "class_name": "SimpleCheckpoint",
        "validations": [
            {
                "batch_request": {
                    "datasource_name": "analygen_silver",
                    "data_connector_name": "default_inferred_data_connector_name",
                    "data_asset_name": data_asset_name,
                },
                "expectation_suite_name": suite_name,
            }
        ],
        "action_list": action_list,
    }

    context.add_checkpoint(**checkpoint_config)
    result = context.run_checkpoint(checkpoint_name=checkpoint_name)

    # Parse results for pipeline integration
    validation_result = result.list_validation_results()[0]
    stats = validation_result.statistics

    summary = {
        "success": result.success,
        "evaluated_expectations": stats.get("evaluated_expectations", 0),
        "successful_expectations": stats.get("successful_expectations", 0),
        "unsuccessful_expectations": stats.get("unsuccessful_expectations", 0),
        "success_pct": stats.get("success_percent", 0),
        "data_asset": data_asset_name,
        "suite": suite_name,
    }

    if not result.success:
        failed = [
            exp for exp in validation_result.results
            if not exp.success
        ]
        logger.error(
            f"Quality check FAILED: {len(failed)} expectations failed. "
            f"Review Data Docs for details."
        )
        for f in failed:
            logger.error(f"  FAILED: {f.expectation_config.expectation_type} "
                        f"on column '{f.expectation_config.kwargs.get('column', 'table')}'")

    return summary


def initialize_ge_context(root_dir: str = "/opt/airflow/great_expectations") -> gx.DataContext:
    """Initialize or load the GE DataContext."""
    try:
        return gx.DataContext(context_root_dir=root_dir)
    except Exception:
        return gx.data_context.FileDataContext.create(project_root_dir=root_dir)
