import pytest

from collector.main import LogCollector
from collector.storage import SQLiteLogStorage


@pytest.mark.anyio
async def test_collector_recovers_and_exports_pending_events(tmp_path):
    db_path = tmp_path / "collector-buffer.db"

    event = {
        "event_id": "event-001",
        "timestamp": "2026-12-06T10:00:00Z",
        "level": "ERROR",
        "message": "Database connection failed",
        "service": "logmind-demo",
        "environment": "development",
        "source": "file"
    }

    # First collector session: buffer an event.
    first_collector = LogCollector(
        buffer_storage=SQLiteLogStorage(db_path)
    )

    assert first_collector.buffer.add(event) is True
    assert first_collector.buffer.size == 1

    # Simulate shutdown.
    first_collector.buffer.close()
    await first_collector.exporter.close()

    # Second collector session: reopen the same database.
    second_collector = LogCollector(
        buffer_storage=SQLiteLogStorage(db_path)
    )

    try:
        assert second_collector.buffer.size == 1

        recovered_events = second_collector.buffer.peek_batch(10)
        assert recovered_events == [event]

        # Simulate successful backend delivery.
        sent_events = []

        async def fake_send_batch(events):
            sent_events.extend(events)
            second_collector.running = False
            return set()

        second_collector.exporter.send_batch = fake_send_batch
        second_collector.running = True

        await second_collector.export_logs()

        assert sent_events == [event]
        assert second_collector.buffer.size == 0

    finally:
        second_collector.running = False
        second_collector.buffer.close()
        await second_collector.exporter.close()

@pytest.mark.anyio
async def test_recovered_events_remain_when_export_fails(tmp_path):
    db_path = tmp_path / "collector-buffer.db"

    event = {
        "event_id": "event-002",
        "level": "ERROR",
        "message": "Payment service unavailable",
        "service": "logmind-demo"
    }

    first_collector = LogCollector(
        buffer_storage=SQLiteLogStorage(db_path)
    )

    first_collector.buffer.add(event)
    first_collector.buffer.close()
    await first_collector.exporter.close()

    second_collector = LogCollector(
        buffer_storage=SQLiteLogStorage(db_path)
    )

    try:
        async def fake_send_batch(events):
            return None

        second_collector.exporter.send_batch = fake_send_batch

        batch = second_collector.buffer.peek_batch(10)
        failed_ids = await second_collector.exporter.send_batch(batch)

        assert failed_ids is None
        assert second_collector.buffer.size == 1
        assert second_collector.buffer.peek_batch(10) == [event]

    finally:
        second_collector.buffer.close()
        await second_collector.exporter.close()