
from datetime import datetime

from collector.metrics import CollectorMetrics


def test_initial_metrics():
    metrics = CollectorMetrics()

    snapshot = metrics.get_snapshot(buffer_size=0)

    assert snapshot["total_collected"] == 0
    assert snapshot["total_exported"] == 0
    assert snapshot["total_failed"] == 0
    assert snapshot["total_dropped"] == 0
    assert snapshot["buffer_size"] == 0
    assert snapshot["last_successful_export"] is None


def test_record_collected():
    metrics = CollectorMetrics()

    metrics.record_collected(5)

    assert metrics.total_collected == 5


def test_record_exported_updates_timestamp():
    metrics = CollectorMetrics()

    metrics.record_exported(3)

    assert metrics.total_exported == 3
    assert isinstance(metrics.last_successful_export, datetime)


def test_record_failed():
    metrics = CollectorMetrics()

    metrics.record_failed(2)

    assert metrics.total_failed == 2


def test_record_dropped():
    metrics = CollectorMetrics()

    metrics.record_dropped(4)

    assert metrics.total_dropped == 4


def test_snapshot_contains_current_buffer_size():
    metrics = CollectorMetrics()
    metrics.record_collected(10)

    snapshot = metrics.get_snapshot(buffer_size=6)

    assert snapshot["total_collected"] == 10
    assert snapshot["buffer_size"] == 6
