from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from schemas.log_query_schema import LogQueryParams
from services import log_query_service


def test_build_es_query_no_filters():
    params = LogQueryParams()
    body = log_query_service.build_es_query(params)

    assert body["query"] == {"match_all": {}}
    assert body["from"] == 0
    assert body["size"] == 50
    assert body["sort"] == [
        {"timestamp": {"order": "desc"}},
        {"event_id": {"order": "desc"}},
    ]


def test_build_es_query_multiple_filters_and_time_range():
    params = LogQueryParams(
        level="ERROR",
        service="payment-service",
        environment="production",
        request_id="req-1",
        trace_id="trace-1",
        start_time=datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
        end_time=datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),
        page=2,
        page_size=25,
        sort="asc",
    )
    body = log_query_service.build_es_query(params)

    filters = body["query"]["bool"]["filter"]
    assert {"term": {"level": "ERROR"}} in filters
    assert {"term": {"service": "payment-service"}} in filters
    assert {"term": {"environment": "production"}} in filters
    assert {"term": {"request_id": "req-1"}} in filters
    assert {"term": {"trace_id": "trace-1"}} in filters
    assert {
        "range": {
            "timestamp": {
                "gte": "2026-01-01T10:00:00+00:00",
                "lte": "2026-01-01T12:00:00+00:00",
            }
        }
    } in filters
    assert body["from"] == 25
    assert body["size"] == 25
    assert body["sort"][0] == {"timestamp": {"order": "asc"}}


@pytest.mark.asyncio
async def test_query_logs_returns_paginated_response(monkeypatch):
    mock_es = AsyncMock()
    mock_es.search.return_value = {
        "hits": {
            "total": {"value": 3, "relation": "eq"},
            "hits": [
                {
                    "_source": {
                        "event_id": "11111111-1111-1111-1111-111111111111",
                        "timestamp": "2026-01-01T10:00:00+00:00",
                        "level": "ERROR",
                        "message": "DB timeout",
                        "service": "payment-service",
                        "environment": "production",
                        "request_id": "req-1",
                        "trace_id": "trace-1",
                    }
                }
            ],
        }
    }

    monkeypatch.setattr(log_query_service, "get_es", lambda: mock_es)

    result = await log_query_service.query_logs(LogQueryParams(page=1, page_size=1))

    assert result.total == 3
    assert result.page == 1
    assert result.page_size == 1
    assert result.total_pages == 3
    assert len(result.items) == 1
    assert result.items[0].service == "payment-service"
    mock_es.search.assert_awaited_once()


@pytest.mark.asyncio
async def test_query_logs_exceeds_max_result_window():
    params = LogQueryParams(page=51, page_size=200)  # offset 10000 + 200 > 10000
    with pytest.raises(ValueError, match="max_result_window"):
        await log_query_service.query_logs(params)