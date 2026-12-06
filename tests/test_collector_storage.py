
import pytest

from collector.storage import SQLiteLogStorage


@pytest.fixture
def storage(tmp_path):
    db_path = tmp_path / "test_buffer.db"

    store = SQLiteLogStorage(db_path)
    store.initialize()

    yield store

    store.close()


def test_storage_initializes_with_wal(storage):
    result = storage.connection.execute(
        "PRAGMA journal_mode"
    ).fetchone()

    assert result[0].lower() == "wal"


def test_insert_and_retrieve_event(storage):
    event = {
        "event_id": "event-1",
        "level": "ERROR",
        "message": "Database connection failed"
    }

    assert storage.insert_event(event) is True
    assert storage.get_events(10) == [event]


def test_duplicate_event_is_ignored(storage):
    event = {
        "event_id": "event-1",
        "level": "ERROR",
        "message": "Database connection failed"
    }

    assert storage.insert_event(event) is True
    assert storage.insert_event(event) is False
    assert storage.count_events() == 1


def test_delete_acknowledged_events(storage):
    events = [
        {
            "event_id": "event-1",
            "level": "INFO",
            "message": "Application started"
        },
        {
            "event_id": "event-2",
            "level": "ERROR",
            "message": "Database failure"
        }
    ]

    for event in events:
        storage.insert_event(event)

    deleted = storage.delete_events({"event-1"})

    assert deleted == 1
    assert storage.count_events() == 1
    assert storage.get_events(10) == [events[1]]


def test_storage_preserves_events_after_reopening(tmp_path):
    db_path = tmp_path / "persistent_buffer.db"

    event = {
        "event_id": "event-1",
        "level": "ERROR",
        "message": "Persistent event"
    }

    first_storage = SQLiteLogStorage(db_path)
    first_storage.initialize()
    first_storage.insert_event(event)
    first_storage.close()

    second_storage = SQLiteLogStorage(db_path)
    second_storage.initialize()

    try:
        assert second_storage.get_events(10) == [event]
    finally:
        second_storage.close()
