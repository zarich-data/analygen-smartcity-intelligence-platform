"""Great Expectations suite: weather domain (Bronze layer)."""
import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest

SUITE_NAME = "weather_bronze_suite"
DATASOURCE_NAME = "weather_postgres"


def build_suite(context: gx.DataContext):
    suite = context.add_or_update_expectation_suite(expectation_suite_name=SUITE_NAME)

    batch_request = RuntimeBatchRequest(
        datasource_name=DATASOURCE_NAME,
        data_connector_name="default_runtime_data_connector_name",
        data_asset_name="bronze.weather",
        runtime_parameters={"query": "SELECT * FROM bronze.weather WHERE observation_timestamp >= NOW() - INTERVAL '48 hours'"},
        batch_identifiers={"default_identifier_name": "daily_run"},
    )

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=SUITE_NAME,
    )

    # Completeness
    for col in ["city", "region", "observation_timestamp", "temperature_c"]:
        validator.expect_column_values_to_not_be_null(column=col)

    # Ghana temperature range: 15–45 °C is physically plausible
    validator.expect_column_values_to_be_between(
        column="temperature_c", min_value=15, max_value=45,
    )

    # Humidity: 0–100%
    validator.expect_column_values_to_be_between(
        column="humidity_pct", min_value=0, max_value=100, mostly=0.999,
    )

    # Rainfall: non-negative
    validator.expect_column_values_to_be_between(
        column="rainfall_mm", min_value=0, max_value=200, mostly=0.999,
    )

    # Wind speed
    validator.expect_column_values_to_be_between(
        column="wind_speed_kmh", min_value=0, max_value=150, mostly=0.999,
    )

    # Sky condition
    validator.expect_column_values_to_be_in_set(
        column="sky_condition",
        value_set=["clear", "partly_cloudy", "cloudy", "overcast", "rain", "heavy_rain", "harmattan"],
    )

    # Known cities
    validator.expect_column_values_to_be_in_set(
        column="city",
        value_set=["accra", "kumasi", "tamale", "cape coast", "sekondi-takoradi",
                   "sunyani", "koforidua", "ho", "bolgatanga", "wa"],
    )

    validator.save_expectation_suite(discard_failed_expectations=False)
    return suite


if __name__ == "__main__":
    context = gx.get_context()
    build_suite(context)
    print("Weather DQ suite built.")
