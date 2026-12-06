
import pytest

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
