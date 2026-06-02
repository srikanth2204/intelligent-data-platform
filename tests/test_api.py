import pytest
from fastapi.testclient import TestClient
from serving.api.main import app, model_container

@pytest.fixture(scope="module")
def client():
    # Force reload/load model (which will trigger mock fallback model in testing env)
    model_container.load_model()
    with TestClient(app) as c:
        yield c

def test_health_endpoint(client):
    """Assert health endpoint check returns status and system details."""
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] in ["healthy", "degraded"]
    assert "model_engine" in data
    assert "system" in data

def test_predict_endpoint_valid_payload(client):
    """Assert successful predictions routing for valid transaction fields."""
    payload = {
        "transaction_id": "9d08e5e1-5e26-4e4b-9721-c5ad119169aa",
        "user_id": "usr_87412",
        "amount": 250.50,
        "tx_count_24h": 3,
        "is_card_present": True
    }
    response = client.post("/predict", json=payload)
    assert response.status_code == 200
    data = response.json()
    assert data["transaction_id"] == payload["transaction_id"]
    assert "is_anomaly" in data
    assert "anomaly_score" in data
    assert isinstance(data["is_anomaly"], bool)
    assert isinstance(data["anomaly_score"], float)

def test_predict_endpoint_invalid_payload(client):
    """Assert validation errors trigger bad request responses."""
    payload = {
        "transaction_id": "9d08e5e1-5e26-4e4b-9721-c5ad119169aa",
        "user_id": "usr_87412",
        # amount must be greater than 0
        "amount": -5.0,
        "tx_count_24h": 3,
        "is_card_present": True
    }
    response = client.post("/predict", json=payload)
    assert response.status_code == 422 # Pydantic validation error
