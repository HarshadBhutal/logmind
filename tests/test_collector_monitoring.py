
import pytest
import asyncio
from datetime import datetime, timezone
from collector.main import LogCollector
from collector.storage import SQLiteLogStorage

def create_collector(tmp_path):
    return LogCollector(
        buffer_storage=SQLiteLogStorage(
            tmp_path / "monitoring.db"
        )
    )


def test_health_snapshot_reports_buffer_size(tmp_path):
    collector = create_collector(tmp_path)

    try:
        event = {
            "event_id": "event-001",
            "level": "ERROR",
            "message": "Database connection failed"
        }

        collector.buffer.add(event)
        snapshot = collector.get_health_snapshot()

        assert snapshot["buffer_size"] == 1
        assert snapshot["total_collected"] == 0

    finally:
        collector.buffer.close()


def test_export_metrics_are_updated(tmp_path):
    collector = create_collector(tmp_path)

    async def fake_send_batch(events):
        return set()

    collector.exporter.send_batch = fake_send_batch

    try:
        event = {
            "event_id": "event-002",
            "level": "ERROR",
            "message": "Payment service failed"
        }

        collector.buffer.add(event)

        async def run_export():
            collector.running = True

            async def stop_after_export(events):
                collector.running = False
                return set()

            collector.exporter.send_batch = stop_after_export
            await collector.export_logs()

        import asyncio
        asyncio.run(run_export())

        snapshot = collector.get_health_snapshot()

        assert snapshot["total_exported"] == 1
        assert snapshot["buffer_size"] == 0
        assert snapshot["last_successful_export"] is not None

    finally:
        collector.buffer.close()


def test_failed_export_metrics_are_updated(tmp_path):
    collector = create_collector(tmp_path)

    async def fake_send_batch(events):
        return None

    collector.exporter.send_batch = fake_send_batch

    try:
        event = {
            "event_id": "event-003",
            "level": "ERROR",
            "message": "Service unavailable"
        }

        collector.buffer.add(event)

        async def run_export():
            collector.running = True

            async def stop_after_failure(events):
                collector.running = False
                return None

            collector.exporter.send_batch = stop_after_failure
            await collector.export_logs()

        import asyncio
        asyncio.run(run_export())

        snapshot = collector.get_health_snapshot()

        assert snapshot["total_failed"] == 1
        assert snapshot["total_exported"] == 0
        assert snapshot["buffer_size"] == 1
        assert snapshot["last_successful_export"] is None

    finally:
        collector.buffer.close()


@pytest.mark.anyio
async def test_collection_metrics_are_updated(tmp_path):
    collector = create_collector(tmp_path)

    event = {
        "event_id": "event-004",
        "level": "ERROR",
        "message": "Database error"
    }

    async def fake_read_lines():
        yield "valid log line"

    collector.reader.read_lines = fake_read_lines
    collector.parser.parse = lambda raw_line: event
    collector.running = True

    try:
        await collector.collect_logs()

        snapshot = collector.get_health_snapshot()

        assert snapshot["total_collected"] == 1
        assert snapshot["buffer_size"] == 1

    finally:
        collector.buffer.close()


@pytest.mark.anyio
async def test_dropped_event_metrics_are_updated(tmp_path, monkeypatch):
    from collector.config import settings

    monkeypatch.setattr(settings, "BUFFER_CAPACITY", 1)

    collector = create_collector(tmp_path)

    events = [
        {"event_id": "event-005", "level": "ERROR", "message": "First"},
        {"event_id": "event-006", "level": "ERROR", "message": "Second"}
    ]

    async def fake_read_lines():
        yield "first log line"
        yield "second log line"

    collector.reader.read_lines = fake_read_lines
    collector.parser.parse = lambda raw_line: events[
        0 if raw_line == "first log line" else 1
    ]
    collector.running = True

    try:
        await collector.collect_logs()

        snapshot = collector.get_health_snapshot()

        assert snapshot["total_collected"] == 1
        assert snapshot["total_dropped"] == 1
        assert snapshot["buffer_size"] == 1

    finally:
        collector.buffer.close()

def test_collector_restores_metrics(tmp_path):
    storage = SQLiteLogStorage(tmp_path / "metrics.db")
    storage.initialize()

    saved_metrics = {
        "total_collected": 100,
        "total_exported": 80,
        "total_failed": 5,
        "total_dropped": 2,
        "buffer_size": 20,
        "last_successful_export": None,
        "status": "stopped",
        "started_at": None,
        "heartbeat_at": None,
        "updated_at": "2026-12-13T10:00:00+00:00",
    }

    storage.save_collector_metrics(saved_metrics)

    collector = LogCollector(buffer_storage=storage)

    assert collector.metrics.total_collected == 100
    assert collector.metrics.total_exported == 80
    assert collector.metrics.total_failed == 5
    assert collector.metrics.total_dropped == 2

    collector.buffer.close()


@pytest.mark.asyncio
async def test_heartbeat_updates_while_collector_is_idle(tmp_path):
    storage = SQLiteLogStorage(tmp_path / "heartbeat.db")
    collector = LogCollector(buffer_storage=storage)

    collector.running = True
    collector.heartbeat_interval = 0.01

    collector._persist_metrics()
    first_heartbeat = storage.get_collector_metrics()["heartbeat_at"]

    heartbeat_task = asyncio.create_task(
        collector._heartbeat_loop()
    )

    await asyncio.sleep(0.05)

    collector.running = False
    await heartbeat_task

    latest = storage.get_collector_metrics()

    assert latest["heartbeat_at"] != first_heartbeat
    assert latest["status"] == "running"

    collector.buffer.close()

def test_collector_status_is_persisted(tmp_path):
    storage = SQLiteLogStorage(tmp_path / "status.db")
    collector = LogCollector(buffer_storage=storage)

    collector.started_at = datetime.now(timezone.utc)
    collector.running = True
    collector._persist_metrics()

    result = storage.get_collector_metrics()
    assert result["status"] == "running"

    collector.running = False
    collector._persist_metrics()

    result = storage.get_collector_metrics()
    assert result["status"] == "stopped"

    collector.buffer.close()    