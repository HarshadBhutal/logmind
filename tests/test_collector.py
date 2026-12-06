from collector.buffer import LogBuffer
from collector.parser import LogParser
from collector.reader import FileReader
import pytest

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