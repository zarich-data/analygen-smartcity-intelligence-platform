"""Great Expectations suite: clickstream domain (Bronze layer)."""
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
import os

SUITE_NAME = "clickstream_bronze_suite"
DATASOURCE_NAME = "clickstream_postgres"


def build_suite(context: gx.DataContext):
    suite = context.add_or_update_expectation_suite(expectation_suite_name=SUITE_NAME)

    batch_request = RuntimeBatchRequest(
        datasource_name=DATASOURCE_NAME,
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="bronze.clickstream",
        runtime_parameters={"query": "SELECT * FROM bronze.clickstream WHERE event_timestamp >= NOW() - INTERVAL '24 hours'"},
        batch_identifiers={"default_identifier_name": "daily_run"},
    )

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=SUITE_NAME,
    )

    # Completeness
    for col in ["event_id", "session_id", "event_type", "event_timestamp"]:
        validator.expect_column_values_to_not_be_null(column=col)

    # Uniqueness
    validator.expect_column_values_to_be_unique(column="event_id")

    # Event types
    validator.expect_column_values_to_be_in_set(
        column="event_type",
        value_set=["page_view", "add_to_cart", "remove_from_cart", "checkout",
                   "search", "app_open", "app_background", "purchase", "rating"],
    )

    # Platform
    validator.expect_column_values_to_be_in_set(
        column="platform",
        value_set=["ios", "android", "web"],
        mostly=0.99,
    )

    # Funnel stage
    validator.expect_column_values_to_be_in_set(
        column="funnel_stage",
        value_set=["discovery", "menu_browse", "cart", "checkout", "post_order"],
        mostly=0.95,
    )

    # Session duration sanity
    validator.expect_column_values_to_be_between(
        column="session_duration_s", min_value=0, max_value=7200, mostly=0.999,
    )

    # Page depth
    validator.expect_column_values_to_be_between(
        column="page_depth", min_value=1, max_value=100, mostly=0.99,
    )

    validator.save_expectation_suite(discard_failed_expectations=False)
    return suite


if __name__ == "__main__":
    context = gx.get_context()
    build_suite(context)
    print("Clickstream DQ suite built.")
