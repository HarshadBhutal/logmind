from unittest.mock import AsyncMock

from elasticsearch.exceptions import TransportError
from fastapi.testclient import TestClient

from controllers import error_pattern_controller
from main import app
from schemas.error_pattern_schema import (
    ErrorPatternQueryResponse,
    ErrorPatternRecord,
)

client = TestClient(app)


def sample_pattern() -> ErrorPatternRecord:
    return ErrorPatternRecord(
        fingerprint="a" * 64,
        normalized_message="timeout connecting to <IP>",
        occurrence_count=42,
        first_seen="2026-01-01T10:00:00Z",
        last_seen="2026-01-01T12:00:00Z",
        affected_services=["payment-service", "billing-service"],
        severity_distribution={"ERROR": 40, "CRITICAL": 2},
        recent_samples=["Timeout connecting to 10.0.0.1"],
    )


def sample_response() -> ErrorPatternQueryResponse:
    return ErrorPatternQueryResponse(
        items=[sample_pattern()],
        total=1,
        page=1,
        page_size=50,
        total_pages=1,
    )


def test_list_error_patterns_with_filters(monkeypatch):
    mock_query = AsyncMock(return_value=sample_response())
    monkeypatch.setattr(error_pattern_controller, "query_error_patterns", mock_query)

    response = client.get(
        "/api/v1/error-patterns",
        params={
            "service": "payment-service",
            "severity": "ERROR",
            "start_time": "2026-01-01T00:00:00Z",
            "end_time": "2026-01-02T00:00:00Z",
            "page": 1,
            "page_size": 50,
            "sort_by": "last_seen",
            "sort_order": "desc",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["items"][0]["occurrence_count"] == 42
    mock_query.assert_awaited_once()


def test_get_error_pattern_by_fingerprint_found(monkeypatch):
    mock_get = AsyncMock(return_value=sample_pattern())
    monkeypatch.setattr(
        error_pattern_controller, "get_error_pattern_by_fingerprint", mock_get
    )

    response = client.get(f"/api/v1/error-patterns/{'a' * 64}")
    assert response.status_code == 200
    assert response.json()["fingerprint"] == "a" * 64


def test_get_error_pattern_by_fingerprint_not_found(monkeypatch):
    mock_get = AsyncMock(return_value=None)
    monkeypatch.setattr(
        error_pattern_controller, "get_error_pattern_by_fingerprint", mock_get
    )

    response = client.get("/api/v1/error-patterns/does-not-exist")
    assert response.status_code == 404


def test_invalid_time_range_returns_422():
    response = client.get(
        "/api/v1/error-patterns",
        params={
            "start_time": "2026-01-02T00:00:00Z",
            "end_time": "2026-01-01T00:00:00Z",
        },
    )
    assert response.status_code == 422


def test_elasticsearch_failure_returns_503(monkeypatch):
    mock_query = AsyncMock(side_effect=TransportError("Connection failed"))
    monkeypatch.setattr(error_pattern_controller, "query_error_patterns", mock_query)

    response = client.get("/api/v1/error-patterns")
    assert response.status_code == 503
    assert response.json()["detail"] == "Error pattern service is temporarily unavailable"