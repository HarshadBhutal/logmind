from unittest.mock import AsyncMock

from elasticsearch.exceptions import TransportError
from fastapi.testclient import TestClient

from controllers import log_query_controller
from main import app
from schemas.log_query_schema import LogQueryResponse, LogRecord

client = TestClient(app)


def sample_response() -> LogQueryResponse:
    return LogQueryResponse(
        items=[
            LogRecord(
                event_id="11111111-1111-1111-1111-111111111111",
                timestamp="2026-01-01T10:00:00Z",
                level="ERROR",
                message="Database connection timeout",
                service="payment-service",
                environment="production",
                request_id="req-123",
                trace_id="trace-456",
            )
        ],
        total=1,
        page=1,
        page_size=50,
        total_pages=1,
    )


def test_get_logs_with_filters(monkeypatch):
    mock_query = AsyncMock(return_value=sample_response())
    monkeypatch.setattr(log_query_controller, "query_logs", mock_query)

    response = client.get(
        "/api/v1/logs",
        params={
            "level": "ERROR",
            "service": "payment-service",
            "environment": "production",
            "request_id": "req-123",
            "trace_id": "trace-456",
            "start_time": "2026-01-01T00:00:00Z",
            "end_time": "2026-01-01T23:59:59Z",
            "page": 1,
            "page_size": 50,
            "sort": "asc",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["items"][0]["level"] == "ERROR"
    assert body["items"][0]["service"] == "payment-service"
    mock_query.assert_awaited_once()


def test_invalid_log_level_returns_422():
    response = client.get("/api/v1/logs", params={"level": "NOT_A_LEVEL"})
    assert response.status_code == 422


def test_invalid_time_range_returns_422():
    response = client.get(
        "/api/v1/logs",
        params={
            "start_time": "2026-01-02T00:00:00Z",
            "end_time": "2026-01-01T00:00:00Z",
        },
    )
    assert response.status_code == 422


def test_naive_timestamp_returns_422():
    response = client.get(
        "/api/v1/logs",
        params={"start_time": "2026-01-01T10:00:00"},
    )
    assert response.status_code == 422


def test_invalid_pagination_and_sort_returns_422():
    assert client.get("/api/v1/logs", params={"page": 0}).status_code == 422
    assert client.get("/api/v1/logs", params={"page_size": 500}).status_code == 422
    assert client.get("/api/v1/logs", params={"sort": "sideways"}).status_code == 422


def test_elasticsearch_failure_returns_503(monkeypatch):
    mock_query = AsyncMock(side_effect=TransportError("Connection failed"))
    monkeypatch.setattr(log_query_controller, "query_logs", mock_query)

    response = client.get("/api/v1/logs")
    assert response.status_code == 503
    assert response.json()["detail"] == "Log query service is temporarily unavailable"