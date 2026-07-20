"""
API Integration Tests
======================
Tests all major FastAPI endpoints.
Requires: uvicorn api.main:app running on localhost:8000

Run: pytest tests/api/test_api_endpoints.py -v
"""
import pytest
import httpx

BASE = "http://localhost:8000"
CLIENT_TIMEOUT = 30.0


@pytest.fixture(scope="session")
def client():
    with httpx.Client(base_url=BASE, timeout=CLIENT_TIMEOUT) as c:
        yield c


class TestHealth:
    def test_health_check(self, client):
        r = client.get("/health")
        assert r.status_code == 200
        data = r.json()
        assert data["status"] == "healthy"

    def test_root_redirects_to_docs(self, client):
        r = client.get("/", follow_redirects=False)
        assert r.status_code in (200, 307, 302)

    def test_openapi_schema(self, client):
        r = client.get("/openapi.json")
        assert r.status_code == 200
        schema = r.json()
        assert "paths" in schema
        assert schema["info"]["title"] == "Analygen SmartCity Intelligence API"


class TestAnalyticsEndpoints:
    def test_revenue_endpoint_returns_data(self, client):
        r = client.get("/analytics/revenue", params={"start_date": "2024-01-01", "end_date": "2024-01-31"})
        assert r.status_code == 200
        data = r.json()
        assert isinstance(data, (list, dict))

    def test_revenue_endpoint_date_validation(self, client):
        r = client.get("/analytics/revenue", params={"start_date": "invalid", "end_date": "2024-01-31"})
        assert r.status_code == 422  # Pydantic validation error

    def test_regional_endpoint(self, client):
        r = client.get("/analytics/regional")
        assert r.status_code == 200


class TestMLChurnEndpoints:
    def test_churn_score_returns_valid_structure(self, client):
        r = client.post("/ml/churn/score", params={
            "customer_id": "test_cust_001",
            "days_since_last_order": 45,
            "order_count_90d": 2,
            "avg_order_value": 35.50,
            "category_diversity": 2,
        })
        assert r.status_code == 200
        data = r.json()
        assert "churn_probability" in data
        assert 0.0 <= data["churn_probability"] <= 1.0
        assert data["churn_risk_tier"] in ("low", "medium", "high", "critical")
        assert "recommended_intervention" in data
        assert "model_version" in data

    def test_churn_score_high_risk_customer(self, client):
        r = client.post("/ml/churn/score", params={
            "customer_id": "test_high_risk",
            "days_since_last_order": 90,
            "order_count_90d": 0,
            "avg_order_value": 15.00,
            "category_diversity": 1,
        })
        assert r.status_code == 200
        data = r.json()
        # Should be high or critical for 90-day inactive customer
        assert data["churn_risk_tier"] in ("high", "critical"), \
            f"Expected high/critical risk for 90-day inactive customer, got {data['churn_risk_tier']}"


class TestMLFraudEndpoints:
    def test_fraud_score_normal_transaction(self, client):
        r = client.post("/ml/fraud/score", params={
            "payment_id": "pay_test_001",
            "amount_ghs": 45.00,
            "customer_id": "cust_test_001",
            "merchant_id": "merch_001",
            "payment_provider": "MTN_MOMO",
            "city": "accra",
        })
        assert r.status_code == 200
        data = r.json()
        assert "fraud_probability" in data
        assert 0.0 <= data["fraud_probability"] <= 1.0
        assert data["risk_tier"] in ("low", "medium", "high", "block")

    def test_fraud_score_suspicious_transaction(self, client):
        r = client.post("/ml/fraud/score", params={
            "payment_id": "pay_susp_001",
            "amount_ghs": 0.50,  # micro transaction
            "customer_id": "cust_suspicious",
            "merchant_id": "merch_001",
            "payment_provider": "VISA",
            "city": "accra",
        })
        assert r.status_code == 200
        # Micro transaction alone won't trigger block, just verify response is valid
        data = r.json()
        assert "fraud_probability" in data


class TestDataQualityEndpoints:
    def test_quality_status_endpoint(self, client):
        r = client.get("/quality/status")
        assert r.status_code == 200
        assert isinstance(r.json(), list)

    def test_quality_status_layer_filter(self, client):
        r = client.get("/quality/status", params={"layer": "bronze"})
        assert r.status_code == 200
        data = r.json()
        for item in data:
            assert item.get("layer") == "bronze", f"Expected layer=bronze, got {item.get('layer')}"
