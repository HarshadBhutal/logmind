from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest
from elasticsearch.exceptions import NotFoundError, TransportError

from schemas.anomaly_schema import AnomalyDetectionRequest, AnomalyQueryParams
from services import anomaly_detection_service as svc


def _make_history(
    totals: list[int],
    error_counts: list[int] | None = None,
    critical_counts: list[int] | None = None,
) -> list[svc.WindowBucket]:
    base = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
    buckets = []
    for i, total in enumerate(totals):
        err = error_counts[i] if error_counts else 0
        crit = critical_counts[i] if critical_counts else 0
        info = max(total - err - crit, 0)
        buckets.append(
            svc.WindowBucket(
                timestamp=base + timedelta(minutes=5 * i),
                total=total,
                level_counts={"INFO": info, "ERROR": err, "CRITICAL": crit},
            )
        )
    return buckets


def test_compute_baseline_mean_std_and_median_mad():
    noisy = [100.0, 100.0, 100.0, 1000.0]

    mean_base = svc.compute_baseline(noisy, method="mean_std")
    mad_base = svc.compute_baseline(noisy, method="median_mad")

    assert mean_base.center == pytest.approx(325.0)
    assert mad_base.center == pytest.approx(100.0)


def test_evaluate_detects_volume_spike_and_drop():
    start = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=5)
    history = _make_history([100, 102, 98, 101, 99])

    spike_bucket = svc.WindowBucket(
        timestamp=start, total=300, level_counts={"INFO": 300}
    )
    spikes = svc.evaluate_anomalies(
        "auth-service", "prod", spike_bucket, history, start, end, 5
    )
    assert any(c.anomaly_type == "VOLUME_SPIKE" for c in spikes)

    drop_bucket = svc.WindowBucket(
        timestamp=start, total=10, level_counts={"INFO": 10}
    )
    drops = svc.evaluate_anomalies(
        "auth-service", "prod", drop_bucket, history, start, end, 5
    )
    assert any(c.anomaly_type == "VOLUME_DROP" for c in drops)


def test_evaluate_detects_error_and_critical_spikes_and_severity_shift():
    start = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=5)
    history = _make_history(
        [100, 100, 100, 100, 100],
        error_counts=[2, 2, 3, 1, 2],
        critical_counts=[0, 0, 0, 0, 0],
    )
    current = svc.WindowBucket(
        timestamp=start,
        total=100,
        level_counts={"INFO": 50, "ERROR": 45, "CRITICAL": 5},
    )

    candidates = svc.evaluate_anomalies(
        "payment-service", "prod", current, history, start, end, 5
    )
    types = {c.anomaly_type for c in candidates}

    assert "ERROR_SPIKE" in types
    assert "CRITICAL_SPIKE" in types
    assert "SEVERITY_SHIFT" in types


def test_evaluate_respects_min_baseline_windows_guard():
    start = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=5)
    short_history = _make_history([100, 100])
    spike = svc.WindowBucket(timestamp=start, total=500, level_counts={"INFO": 500})

    candidates = svc.evaluate_anomalies(
        "api", "prod", spike, short_history, start, end, 5, min_baseline_windows=3
    )
    assert candidates == []


@pytest.mark.asyncio
async def test_upsert_anomaly_deduplicates_active_anomaly_within_cooldown(monkeypatch):
    mock_es = AsyncMock()
    start = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)
    end = start + timedelta(minutes=5)

    existing_doc = {
        "anomaly_id": "existing-id",
        "anomaly_type": "VOLUME_SPIKE",
        "severity": "MEDIUM",
        "severity_rank": 2,
        "status": "ACTIVE",
        "service": "api",
        "environment": "prod",
        "affected_services": ["api"],
        "first_detected": (start - timedelta(minutes=5)).isoformat(),
        "last_detected": start.isoformat(),
        "occurrence_count": 1,
        "window_start": (start - timedelta(minutes=5)).isoformat(),
        "window_end": start.isoformat(),
        "window_minutes": 5,
        "metrics": {},
        "description": "old",
    }
    mock_es.search = AsyncMock(
        return_value={"hits": {"hits": [{"_source": existing_doc}]}}
    )
    monkeypatch.setattr(svc, "get_es", lambda: mock_es)

    candidate = svc.DetectionCandidate(
        anomaly_type="VOLUME_SPIKE",
        severity="HIGH",
        service="api",
        environment="prod",
        window_start=start,
        window_end=end,
        window_minutes=5,
        metrics={"current_volume": 400},
        description="escalated",
    )

    record, created = await svc.upsert_anomaly(candidate, cooldown_minutes=30)

    assert created is False
    assert record.anomaly_id == "existing-id"
    assert record.occurrence_count == 2
    assert record.severity == "HIGH"
    assert record.severity_rank == 3
    mock_es.index.assert_awaited_once()


@pytest.mark.asyncio
async def test_run_anomaly_detection_handles_es_failure_gracefully(monkeypatch):
    mock_es = AsyncMock()
    mock_es.search = AsyncMock(side_effect=TransportError("ES down"))
    monkeypatch.setattr(svc, "get_es", lambda: mock_es)

    result = await svc.run_anomaly_detection(
        AnomalyDetectionRequest(
            reference_time=datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        )
    )

    assert result.anomalies_detected == 0
    assert len(result.errors) == 1


@pytest.mark.asyncio
async def test_get_anomaly_by_id_returns_none_on_not_found(monkeypatch):
    mock_es = AsyncMock()
    mock_es.get = AsyncMock(side_effect=NotFoundError("not found", {}, {}))
    monkeypatch.setattr(svc, "get_es", lambda: mock_es)

    assert await svc.get_anomaly_by_id("missing-id") is None


def test_build_anomaly_query_includes_filters_and_pagination():
    params = AnomalyQueryParams(
        service="auth-service",
        environment="prod",
        severity="HIGH",
        anomaly_type="ERROR_SPIKE",
        status="ACTIVE",
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-02T00:00:00Z",
        page=2,
        page_size=25,
        sort_by="severity_rank",
        sort_order="desc",
    )
    body = svc.build_anomaly_query(params)

    assert body["from"] == 25
    assert body["size"] == 25
    assert body["sort"][0] == {"severity_rank": {"order": "desc"}}
    assert len(body["query"]["bool"]["filter"]) == 6