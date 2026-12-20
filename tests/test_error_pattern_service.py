from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest
from elasticsearch.exceptions import NotFoundError, TransportError

from ingestion.schemas import LogEvent
from schemas.error_pattern_schema import ErrorPatternQueryParams
from services import error_pattern_service


def test_normalize_message_replaces_dynamic_values():
    msg1 = (
        "Failed request 550e8400-e29b-41d4-a716-446655440000 "
        "from 192.168.1.10 at 2026-01-01T10:15:30Z "
        "file /var/log/app/error.log code 503"
    )
    msg2 = (
        "  FAILED   request 11111111-2222-3333-4444-555555555555 "
        "from 10.0.0.5 at 2026-02-02T12:00:00+00:00 "
        "file /opt/service/run.log code 504  "
    )

    norm1 = error_pattern_service.normalize_message(msg1)
    norm2 = error_pattern_service.normalize_message(msg2)

    assert norm1 == norm2
    assert "<UUID>" in norm1
    assert "<IP>" in norm1
    assert "<TIMESTAMP>" in norm1
    assert "<PATH>" in norm1
    assert "<NUM>" in norm1


def test_generate_fingerprint_is_deterministic():
    norm = "database timeout after <NUM> ms"
    fp1 = error_pattern_service.generate_fingerprint(norm)
    fp2 = error_pattern_service.generate_fingerprint(norm)

    assert fp1 == fp2
    assert len(fp1) == 64


@pytest.mark.asyncio
async def test_record_error_patterns_ignores_non_error_levels(monkeypatch):
    mock_es = AsyncMock()
    monkeypatch.setattr(error_pattern_service, "get_es", lambda: mock_es)

    events = [
        LogEvent(level="INFO", message="Started", service="api"),
        LogEvent(level="DEBUG", message="Debug msg", service="api"),
    ]

    await error_pattern_service.record_error_patterns(events)
    mock_es.update.assert_not_awaited()


@pytest.mark.asyncio
async def test_record_error_patterns_upserts_error_events(monkeypatch):
    mock_es = AsyncMock()
    monkeypatch.setattr(error_pattern_service, "get_es", lambda: mock_es)

    events = [
        LogEvent(
            timestamp=datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
            level="ERROR",
            message="Timeout connecting to 10.0.0.1",
            service="payment-service",
        ),
        LogEvent(
            timestamp=datetime(2026, 1, 1, 10, 1, tzinfo=timezone.utc),
            level="CRITICAL",
            message="Timeout connecting to 10.0.0.2",
            service="billing-service",
        ),
    ]

    await error_pattern_service.record_error_patterns(events)

    assert mock_es.update.await_count == 2
    first_id = mock_es.update.await_args_list[0].kwargs["id"]
    second_id = mock_es.update.await_args_list[1].kwargs["id"]
    assert first_id == second_id


@pytest.mark.asyncio
async def test_record_error_patterns_handles_es_failure_gracefully(monkeypatch):
    mock_es = AsyncMock()
    mock_es.update.side_effect = TransportError("ES down")
    monkeypatch.setattr(error_pattern_service, "get_es", lambda: mock_es)

    events = [
        LogEvent(level="ERROR", message="DB crash", service="api"),
    ]

    # Should not raise
    await error_pattern_service.record_error_patterns(events)


def test_build_error_pattern_query_filters_and_sorting():
    params = ErrorPatternQueryParams(
        service="payment-service",
        severity="ERROR",
        start_time=datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
        end_time=datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc),
        page=2,
        page_size=20,
        sort_by="last_seen",
        sort_order="asc",
    )

    body = error_pattern_service.build_error_pattern_query(params)
    filters = body["query"]["bool"]["filter"]

    assert {"term": {"affected_services": "payment-service"}} in filters
    assert {"range": {"severity_distribution.ERROR": {"gt": 0}}} in filters
    assert {
        "range": {
            "last_seen": {
                "gte": "2026-01-01T00:00:00+00:00",
                "lte": "2026-01-02T00:00:00+00:00",
            }
        }
    } in filters
    assert body["from"] == 20
    assert body["size"] == 20
    assert body["sort"][0] == {"last_seen": {"order": "asc"}}


@pytest.mark.asyncio
async def test_get_error_pattern_by_fingerprint_not_found(monkeypatch):
    mock_es = AsyncMock()
    mock_es.get.side_effect = NotFoundError("not found", meta=None, body=None)
    monkeypatch.setattr(error_pattern_service, "get_es", lambda: mock_es)

    result = await error_pattern_service.get_error_pattern_by_fingerprint("missing-fp")
    assert result is None