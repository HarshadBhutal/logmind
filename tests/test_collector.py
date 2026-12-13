from collector.buffer import LogBuffer
from collector.parser import LogParser
from collector.reader import FileReader
import pytest
from collector.main import LogCollector
from collector.storage import SQLiteLogStorage


def create_collector(tmp_path):
    return LogCollector(
        buffer_storage=SQLiteLogStorage(
            tmp_path / "monitoring.db"
        )
    )

def test_buffer_acknowledgement():
    buffer = LogBuffer(capacity=5)

    first = {
        "event_id": "test-event-1",
        "message": "First"
    }

    second = {
        "event_id": "test-event-2",
        "message": "Second"
    }

    buffer.add(first)
    buffer.add(second)

    batch = buffer.peek_batch(2)

    assert batch == [first, second]
    assert buffer.size == 2

    buffer.acknowledge(2)

    assert buffer.size == 0


def test_failed_delivery_keeps_events():
    buffer = LogBuffer(capacity=5)

    event = {
        "event_id": "test-event-3",
        "message": "Test"
    }
    buffer.add(event)

    # Simulate failed delivery: do not acknowledge.
    batch = buffer.peek_batch(1)

    assert batch == [event]
    assert buffer.size == 1

    # The same event is available for another attempt.
    assert buffer.peek_batch(1) == [event]


def test_invalid_acknowledgement():
    buffer = LogBuffer(capacity=5)
    buffer.add({
        "event_id": "test-event-4",
        "message": "Test"
    })

    with pytest.raises(ValueError):
        buffer.acknowledge(2)


def test_parser_generates_event_id():
    parser = LogParser()

    event = parser.parse(
        '{"level": "ERROR", "message": "Database failed"}'
    )

    assert event is not None
    assert "event_id" in event
    assert len(event["event_id"]) == 36


def test_parser_preserves_existing_event_id():
    parser = LogParser()

    event = parser.parse(
        '{"event_id": "test-event-123", '
        '"level": "ERROR", '
        '"message": "Database failed"}'
    )

    assert event is not None
    assert event["event_id"] == "test-event-123"

def test_acknowledge_ids_removes_only_successful_events():
    buffer = LogBuffer(capacity=5)

    events = [
        {"event_id": "1"},
        {"event_id": "2"},
        {"event_id": "3"},
    ]

    for event in events:
        buffer.add(event)

    # Events 1 and 3 were successfully delivered.
    acknowledged = buffer.acknowledge_ids({"1", "3"})

    assert acknowledged == 2
    assert buffer.size == 1
    assert buffer.peek_batch(5) == [{"event_id": "2"}]


def test_acknowledge_ids_with_no_failures():
    buffer = LogBuffer(capacity=5)

    buffer.add({"event_id": "1"})
    buffer.add({"event_id": "2"})

    acknowledged = buffer.acknowledge_ids(set())

    assert acknowledged == 0
    assert buffer.size == 2

@pytest.mark.anyio
async def test_partial_export_failure_acknowledges_only_successful_events(tmp_path):
    collector = create_collector(tmp_path)

    events = [
        {"event_id": "event-1", "level": "INFO", "message": "First"},
        {"event_id": "event-2", "level": "ERROR", "message": "Second"}
    ]

    collector.buffer.add(events[0])
    collector.buffer.add(events[1])

    async def fake_send_batch(batch):
        return {"event-2"}

    collector.exporter.send_batch = fake_send_batch

    try:
        async def run_export():
            collector.running = True

            async def stop_after_export(batch):
                collector.running = False
                return {"event-2"}

            collector.exporter.send_batch = stop_after_export
            await collector.export_logs()

        await run_export()

        remaining = collector.buffer.peek_batch(10)

        assert len(remaining) == 1
        assert remaining[0]["event_id"] == "event-2"

        snapshot = collector.get_health_snapshot()

        assert snapshot["total_exported"] == 1
        assert snapshot["total_failed"] == 1
        assert snapshot["buffer_size"] == 1

    finally:
        collector.buffer.close()

def test_duplicate_event_is_not_counted_as_dropped():
    buffer = LogBuffer(capacity=5)

    event = {
        "event_id": "event-001",
        "level": "ERROR",
        "message": "Database error"
    }

    try:
        assert buffer.add(event) is True
        assert buffer.add(event) is False

        assert buffer.size == 1
        assert buffer.dropped == 0

    finally:
        buffer.close()


def test_buffer_full_increments_dropped_count():
    buffer = LogBuffer(capacity=1)

    first = {
        "event_id": "event-001",
        "level": "INFO",
        "message": "First event"
    }

    second = {
        "event_id": "event-002",
        "level": "ERROR",
        "message": "Second event"
    }

    try:
        assert buffer.add(first) is True
        assert buffer.add(second) is False

        assert buffer.size == 1
        assert buffer.dropped == 1

    finally:
        buffer.close()

def test_duplicate_event_when_buffer_full_is_not_counted_as_dropped():
    buffer = LogBuffer(capacity=1)
    event = {
        "event_id": "event-001",
        "level": "INFO",
        "message": "First"
    }

    try:
        assert buffer.add(event) is True
        assert buffer.add(event) is False
        assert buffer.size == 1
        assert buffer.dropped == 0
    finally:
        buffer.close()


def test_acknowledgement_mismatch_raises(tmp_path):
    storage = SQLiteLogStorage(tmp_path / "ack.db")
    collector = LogCollector(buffer_storage=storage)

    try:
        collector.buffer.acknowledge_ids = lambda event_ids: 0

        with pytest.raises(
            RuntimeError,
            match="Acknowledgement mismatch"
        ):
            collector._acknowledge_successful_events(
                {"event-001"}
            )

    finally:
        collector.buffer.close()
