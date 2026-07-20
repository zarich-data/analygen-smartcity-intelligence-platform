"""Great Expectations suite: mobile_money domain (Bronze layer)."""
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.checkpoint import SimpleCheckpoint
import os

SUITE_NAME = "mobile_money_bronze_suite"
DATASOURCE_NAME = "mobile_money_postgres"


def build_suite(context: gx.DataContext):
    suite = context.add_or_update_expectation_suite(expectation_suite_name=SUITE_NAME)

    batch_request = RuntimeBatchRequest(
        datasource_name=DATASOURCE_NAME,
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="bronze.mobile_money",
        runtime_parameters={"query": "SELECT * FROM bronze.mobile_money WHERE event_timestamp >= NOW() - INTERVAL '24 hours'"},
        batch_identifiers={"default_identifier_name": "daily_run"},
    )

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=SUITE_NAME,
    )

    # Completeness
    for col in ["transaction_id", "customer_id", "provider", "amount_ghs", "status", "event_timestamp"]:
        validator.expect_column_values_to_not_be_null(column=col)

    # Uniqueness
    validator.expect_column_values_to_be_unique(column="transaction_id")

    # Providers
    validator.expect_column_values_to_be_in_set(
        column="provider",
        value_set=["MTN", "VODAFONE", "AIRTELTIGO"],
    )

    # Transaction types
    validator.expect_column_values_to_be_in_set(
        column="transaction_type",
        value_set=["topup", "withdrawal", "transfer", "payment", "cashout"],
    )

    # Status
    validator.expect_column_values_to_be_in_set(
        column="status",
        value_set=["success", "failed", "pending", "reversed"],
    )

    # Amounts
    validator.expect_column_values_to_be_between(column="amount_ghs", min_value=0.01, max_value=10_000)
    validator.expect_column_values_to_be_between(column="fee_ghs", min_value=0, max_value=500, mostly=0.999)

    validator.save_expectation_suite(discard_failed_expectations=False)
    return suite


if __name__ == "__main__":
    context = gx.get_context()
    build_suite(context)
    print("Mobile money DQ suite built.")
