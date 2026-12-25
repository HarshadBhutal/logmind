from unittest.mock import AsyncMock

from elasticsearch.exceptions import TransportError
from fastapi.testclient import TestClient

from controllers import anomaly_controller
from main import app
from schemas.anomaly_schema import (
    AnomalyDetectionResponse,
    AnomalyQueryResponse,
    AnomalyRecord,
)

client = TestClient(app)


def sample_anomaly() -> AnomalyRecord:
    return AnomalyRecord(
        anomaly_id="b" * 64,
        anomaly_type="ERROR_SPIKE",
        severity="HIGH",
        severity_rank=3,
        status="ACTIVE",
        service="payment-service",
        environment="prod",
        affected_services=["payment-service"],
        first_detected="2026-01-01T10:00:00Z",
        last_detected="2026-01-01T10:15:00Z",
        occurrence_count=3,
        window_start="2026-01-01T10:10:00Z",
        window_end="2026-01-01T10:15:00Z",
        window_minutes=5,
        metrics={"current_error_rate": 0.42, "baseline_error_rate": 0.02},
        description="ERROR log spike on payment-service (prod)",
    )


def sample_query_response() -> AnomalyQueryResponse:
    return AnomalyQueryResponse(
        items=[sample_anomaly()],
        total=1,
        page=1,
        page_size=50,
        total_pages=1,
    )


def test_list_anomalies_with_filters(monkeypatch):
    mock_query = AsyncMock(return_value=sample_query_response())
    monkeypatch.setattr(anomaly_controller, "query_anomalies", mock_query)

    response = client.get(
        "/api/v1/anomalies",
        params={
            "service": "payment-service",
            "environment": "prod",
            "severity": "HIGH",
            "anomaly_type": "ERROR_SPIKE",
            "status": "ACTIVE",
            "start_time": "2026-01-01T00:00:00Z",
            "end_time": "2026-01-02T00:00:00Z",
            "page": 1,
            "page_size": 50,
            "sort_by": "last_detected",
            "sort_order": "desc",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["items"][0]["anomaly_type"] == "ERROR_SPIKE"
    mock_query.assert_awaited_once()


def test_get_anomaly_by_id_found(monkeypatch):
    mock_get = AsyncMock(return_value=sample_anomaly())
    monkeypatch.setattr(anomaly_controller, "get_anomaly_by_id", mock_get)

    response = client.get(f"/api/v1/anomalies/{'b' * 64}")
    assert response.status_code == 200
    assert response.json()["anomaly_id"] == "b" * 64


def test_get_anomaly_by_id_not_found(monkeypatch):
    mock_get = AsyncMock(return_value=None)
    monkeypatch.setattr(anomaly_controller, "get_anomaly_by_id", mock_get)

    response = client.get("/api/v1/anomalies/does-not-exist")
    assert response.status_code == 404


def test_invalid_time_range_returns_422():
    response = client.get(
        "/api/v1/anomalies",
        params={
            "start_time": "2026-01-02T00:00:00Z",
            "end_time": "2026-01-01T00:00:00Z",
        },
    )
    assert response.status_code == 422


def test_elasticsearch_failure_returns_503(monkeypatch):
    mock_query = AsyncMock(side_effect=TransportError("Connection failed"))
    monkeypatch.setattr(anomaly_controller, "query_anomalies", mock_query)

    response = client.get("/api/v1/anomalies")
    assert response.status_code == 503
    assert response.json()["detail"] == "Anomaly service is temporarily unavailable"


def test_trigger_anomaly_detection(monkeypatch):
    mock_run = AsyncMock(
        return_value=AnomalyDetectionResponse(
            window_start="2026-01-01T10:10:00Z",
            window_end="2026-01-01T10:15:00Z",
            window_minutes=5,
            baseline_windows=12,
            baseline_method="mean_std",
            services_evaluated=1,
            anomalies_detected=1,
            anomalies_created=1,
            anomalies_updated=0,
            anomalies=[sample_anomaly()],
        )
    )
    monkeypatch.setattr(anomaly_controller, "run_anomaly_detection", mock_run)

    response = client.post(
        "/api/v1/anomalies/detect",
        json={"window_minutes": 5, "baseline_windows": 12},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["anomalies_detected"] == 1
    assert body["anomalies_created"] == 1
    mock_run.assert_awaited_once()