
from collector.storage import SQLiteLogStorage


def test_events_survive_database_restart(tmp_path):
    db_path = tmp_path / "logmind-buffer.db"

    event = {
        "event_id": "event-001",
        "level": "ERROR",
        "message": "Database connection failed",
        "service": "logmind-demo"
    }

    # First application session: store an event.
    storage = SQLiteLogStorage(db_path)
    storage.initialize()

    inserted = storage.insert_event(event)

    assert inserted is True
    assert storage.count_events() == 1

    storage.close()

    # Second application session: reopen the same database.
    recovered_storage = SQLiteLogStorage(db_path)
    recovered_storage.initialize()

    recovered_events = recovered_storage.get_events(limit=10)

    assert len(recovered_events) == 1
    assert recovered_events[0] == event
    assert recovered_storage.count_events() == 1

    recovered_storage.close()
