from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from schemas.analytics_schema import (
    AnalyticsFilterParams,
    ServiceAnalyticsParams,
    TimeSeriesParams,
)
from services import analytics_service


def test_build_filter_query_no_filters():
    assert analytics_service.build_filter_query(AnalyticsFilterParams()) == {
        "match_all": {}
    }


def test_build_filter_query_with_all_filters():
    params = AnalyticsFilterParams(
        service="payment-service",
        environment="production",
        severity="ERROR",
        start_time=datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        end_time=datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc),
    )
    query = analytics_service.build_filter_query(params)
    filters = query["bool"]["filter"]

    assert {"term": {"service": "payment-service"}} in filters
    assert {"term": {"environment": "production"}} in filters
    assert {"term": {"level": "ERROR"}} in filters
    assert {
        "range": {
            "timestamp": {
                "gte": "2026-01-01T00:00:00+00:00",
                "lte": "2026-01-02T00:00:00+00:00",
            }
        }
    } in filters


@pytest.mark.asyncio
async def test_get_log_summary_with_data(monkeypatch):
    mock_es = AsyncMock()
    mock_es.search.return_value = {
        "hits": {"total": {"value": 10, "relation": "eq"}},
        "aggregations": {
            "by_severity": {
                "buckets": [
                    {"key": "INFO", "doc_count": 6},
                    {"key": "ERROR", "doc_count": 3},
                    {"key": "CRITICAL", "doc_count": 1},
                ]
            },
            "by_service": {
                "buckets": [
                    {"key": "auth-service", "doc_count": 6},
                    {"key": "payment-service", "doc_count": 4},
                ]
            },
        },
    }
    monkeypatch.setattr(analytics_service, "get_es", lambda: mock_es)

    result = await analytics_service.get_log_summary(AnalyticsFilterParams())

    assert result.total_logs == 10
    assert result.error_count == 3
    assert result.critical_count == 1
    assert result.error_rate == 0.4
    assert result.by_severity["INFO"] == 6
    assert result.by_severity["WARNING"] == 0
    assert result.by_service == {"auth-service": 6, "payment-service": 4}


@pytest.mark.asyncio
async def test_get_log_summary_empty_dataset(monkeypatch):
    mock_es = AsyncMock()
    mock_es.search.return_value = {
        "hits": {"total": {"value": 0, "relation": "eq"}},
        "aggregations": {
            "by_severity": {"buckets": []},
            "by_service": {"buckets": []},
        },
    }
    monkeypatch.setattr(analytics_service, "get_es", lambda: mock_es)

    result = await analytics_service.get_log_summary(AnalyticsFilterParams())

    assert result.total_logs == 0
    assert result.error_count == 0
    assert result.critical_count == 0
    assert result.error_rate == 0.0
    assert result.by_service == {}
    assert all(count == 0 for count in result.by_severity.values())


@pytest.mark.asyncio
async def test_get_log_timeseries_tracks_volume_change(monkeypatch):
    mock_es = AsyncMock()
    mock_es.search.return_value = {
        "hits": {"total": {"value": 30, "relation": "eq"}},
        "aggregations": {
            "over_time": {
                "buckets": [
                    {
                        "key_as_string": "2026-01-01T00:00:00.000Z",
                        "doc_count": 10,
                        "by_severity": {"buckets": [{"key": "ERROR", "doc_count": 2}]},
                    },
                    {
                        "key_as_string": "2026-01-01T01:00:00.000Z",
                        "doc_count": 20,
                        "by_severity": {"buckets": [{"key": "CRITICAL", "doc_count": 1}]},
                    },
                ]
            }
        },
    }
    monkeypatch.setattr(analytics_service, "get_es", lambda: mock_es)

    result = await analytics_service.get_log_timeseries(
        TimeSeriesParams(interval="hourly")
    )

    assert result.interval == "1h"
    assert len(result.buckets) == 2
    assert result.buckets[0].volume_change == 0
    assert result.buckets[0].percent_change is None
    assert result.buckets[1].volume_change == 10
    assert result.buckets[1].percent_change == 100.0


@pytest.mark.asyncio
async def test_get_service_comparison_ranks_top_errors(monkeypatch):
    mock_es = AsyncMock()
    mock_es.search.return_value = {
        "hits": {"total": {"value": 100, "relation": "eq"}},
        "aggregations": {
            "by_service": {
                "buckets": [
                    {
                        "key": "auth-service",
                        "doc_count": 60,
                        "by_severity": {"buckets": [{"key": "ERROR", "doc_count": 2}]},
                    },
                    {
                        "key": "payment-service",
                        "doc_count": 40,
                        "by_severity": {
                            "buckets": [
                                {"key": "ERROR", "doc_count": 8},
                                {"key": "CRITICAL", "doc_count": 2},
                            ]
                        },
                    },
                ]
            }
        },
    }
    monkeypatch.setattr(analytics_service, "get_es", lambda: mock_es)

    result = await analytics_service.get_service_comparison(
        ServiceAnalyticsParams(top_n=1)
    )

    assert result.total_logs == 100
    assert len(result.services) == 2
    assert len(result.top_error_services) == 1
    assert result.top_error_services[0].service == "payment-service"
    assert result.top_error_services[0].error_rate == 0.25
    assert result.top_error_services[0].share_of_total == 0.4