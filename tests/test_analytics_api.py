from unittest.mock import AsyncMock

from elasticsearch.exceptions import TransportError
from fastapi.testclient import TestClient

from controllers import analytics_controller
from main import app
from schemas.analytics_schema import (
    AppliedFilters,
    LogSummaryResponse,
    ServiceComparisonResponse,
    ServiceDetailResponse,
    TimeSeriesResponse,
)

client = TestClient(app)


def _zero_severities():
    return {
        "TRACE": 0,
        "DEBUG": 0,
        "INFO": 0,
        "WARNING": 0,
        "ERROR": 0,
        "CRITICAL": 0,
    }


def test_summary_endpoint_success(monkeypatch):
    mock_fn = AsyncMock(
        return_value=LogSummaryResponse(
            total_logs=4,
            error_count=1,
            critical_count=1,
            error_rate=0.5,
            by_severity={**_zero_severities(), "INFO": 2, "ERROR": 1, "CRITICAL": 1},
            by_service={"payment-service": 4},
            filters=AppliedFilters(service="payment-service", environment="production"),
        )
    )
    monkeypatch.setattr(analytics_controller, "get_log_summary", mock_fn)

    resp = client.get(
        "/api/v1/analytics/summary",
        params={"service": "payment-service", "environment": "production"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total_logs"] == 4
    assert body["error_rate"] == 0.5
    mock_fn.assert_awaited_once()


def test_timeseries_endpoint_success(monkeypatch):
    mock_fn = AsyncMock(
        return_value=TimeSeriesResponse(
            interval="1d",
            total_logs=0,
            buckets=[],
            filters=AppliedFilters(),
        )
    )
    monkeypatch.setattr(analytics_controller, "get_log_timeseries", mock_fn)

    resp = client.get("/api/v1/analytics/timeseries", params={"interval": "daily"})
    assert resp.status_code == 200
    assert resp.json()["interval"] == "1d"
    assert resp.json()["buckets"] == []


def test_services_comparison_endpoint_success(monkeypatch):
    mock_fn = AsyncMock(
        return_value=ServiceComparisonResponse(
            total_logs=0,
            services=[],
            top_error_services=[],
            filters=AppliedFilters(),
        )
    )
    monkeypatch.setattr(analytics_controller, "get_service_comparison", mock_fn)

    resp = client.get("/api/v1/analytics/services", params={"top_n": 5})
    assert resp.status_code == 200
    assert resp.json()["services"] == []


def test_service_detail_endpoint_success(monkeypatch):
    mock_fn = AsyncMock(
        return_value=ServiceDetailResponse(
            service="auth-service",
            total_logs=0,
            error_count=0,
            critical_count=0,
            error_rate=0.0,
            by_severity=_zero_severities(),
            interval="1h",
            timeseries=[],
            filters=AppliedFilters(service="auth-service"),
        )
    )
    monkeypatch.setattr(analytics_controller, "get_service_detail", mock_fn)

    resp = client.get("/api/v1/analytics/services/auth-service")
    assert resp.status_code == 200
    assert resp.json()["service"] == "auth-service"


def test_invalid_parameters_return_422():
    assert (
        client.get("/api/v1/analytics/summary", params={"severity": "INVALID"}).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/analytics/summary",
            params={"start_time": "2026-01-01T10:00:00"},  # missing timezone
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/api/v1/analytics/summary",
            params={
                "start_time": "2026-01-02T00:00:00Z",
                "end_time": "2026-01-01T00:00:00Z",
            },
        ).status_code
        == 422
    )
    assert (
        client.get("/api/v1/analytics/timeseries", params={"interval": "2y"}).status_code
        == 422
    )


def test_elasticsearch_failure_returns_503(monkeypatch):
    mock_fn = AsyncMock(side_effect=TransportError("Connection failed"))
    monkeypatch.setattr(analytics_controller, "get_log_summary", mock_fn)

    resp = client.get("/api/v1/analytics/summary")
    assert resp.status_code == 503
    assert resp.json()["detail"] == "Analytics service is temporarily unavailable"