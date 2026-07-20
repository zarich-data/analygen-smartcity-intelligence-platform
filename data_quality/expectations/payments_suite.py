"""
Great Expectations suite: payments domain (Bronze layer).
Run via: python data_quality/expectations/payments_suite.py
Or via the Airflow DQ DAG.
"""
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.checkpoint import SimpleCheckpoint
import pandas as pd
import os

SUITE_NAME = "payments_bronze_suite"
DATASOURCE_NAME = "payments_postgres"
PG_CONN = os.getenv("POSTGRES_CONN", "postgresql://analygen:analygen@localhost:5432/analygen")


def build_suite(context: gx.DataContext):
    suite = context.add_or_update_expectation_suite(expectation_suite_name=SUITE_NAME)

    batch_request = RuntimeBatchRequest(
        datasource_name=DATASOURCE_NAME,
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="bronze.payments",
        runtime_parameters={"query": "SELECT * FROM bronze.payments WHERE event_timestamp >= NOW() - INTERVAL '24 hours'"},
        batch_identifiers={"default_identifier_name": "daily_run"},
    )

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=SUITE_NAME,
    )

    # ── Completeness ──────────────────────────────────────────────────────────
    for col in ["payment_id", "order_id", "customer_id", "amount_ghs", "event_timestamp"]:
        validator.expect_column_values_to_not_be_null(column=col)

    # ── Uniqueness ────────────────────────────────────────────────────────────
    validator.expect_column_values_to_be_unique(column="payment_id")

    # ── Value sets ────────────────────────────────────────────────────────────
    validator.expect_column_values_to_be_in_set(
        column="payment_status",
        value_set=["pending", "completed", "failed", "refunded", "reversed"],
    )
    validator.expect_column_values_to_be_in_set(
        column="payment_method",
        value_set=["mobile_money", "card", "cash", "wallet", "bank_transfer"],
    )

    # ── Ranges ────────────────────────────────────────────────────────────────
    validator.expect_column_values_to_be_between(
        column="amount_ghs", min_value=0.01, max_value=50_000,
        mostly=0.999,  # allow 0.1% outliers for extraordinary orders
    )
    validator.expect_column_values_to_be_between(
        column="platform_fee_ghs", min_value=0, max_value=5_000, mostly=0.999,
    )
    validator.expect_column_values_to_be_between(
        column="processing_time_ms", min_value=0, max_value=30_000, mostly=0.99,
    )

    # ── Freshness ─────────────────────────────────────────────────────────────
    validator.expect_column_values_to_be_between(
        column="event_timestamp",
        min_value="2023-01-01",
        max_value="now",
    )

    # ── Row count ─────────────────────────────────────────────────────────────
    validator.expect_table_row_count_to_be_between(min_value=100, max_value=10_000_000)

    # ── Non-negative fee ──────────────────────────────────────────────────────
    validator.expect_column_values_to_be_between(column="platform_fee_ghs", min_value=0)

    validator.save_expectation_suite(discard_failed_expectations=False)
    return suite


def run_checkpoint(context: gx.DataContext):
    checkpoint = SimpleCheckpoint(
        name=f"{SUITE_NAME}_checkpoint",
        data_context=context,
        validations=[{
            "batch_request": RuntimeBatchRequest(
                datasource_name=DATASOURCE_NAME,
                data_connector_name="default_runtime_data_connector_name",
                data_asset_name="bronze.payments",
                runtime_parameters={"query": "SELECT * FROM bronze.payments WHERE event_timestamp >= NOW() - INTERVAL '24 hours'"},
                batch_identifiers={"default_identifier_name": "daily_run"},
            ),
            "expectation_suite_name": SUITE_NAME,
        }],
        run_name_template="%Y%m%d-%H%M%S-payments",
        action_list=[
            {"name": "store_validation_result", "action": {"class_name": "StoreValidationResultAction"}},
            {"name": "store_evaluation_params", "action": {"class_name": "StoreEvaluationParametersAction"}},
            {"name": "update_data_docs", "action": {"class_name": "UpdateDataDocsAction"}},
        ],
    )
    result = checkpoint.run()
    return result


if __name__ == "__main__":
    context = gx.get_context()
    build_suite(context)
    result = run_checkpoint(context)
    print(f"Payments DQ suite: {'PASSED' if result['success'] else 'FAILED'}")
    if not result["success"]:
        exit(1)
