
from collector.storage import SQLiteLogStorage


def test_save_and_retrieve_collector_metrics(tmp_path):
    db_path = tmp_path / "metrics.db"

    storage = SQLiteLogStorage(db_path)
    storage.initialize()

    metrics = {
        "total_collected": 100,
        "total_exported": 90,
        "total_failed": 5,
        "total_dropped": 2,
        "buffer_size": 10,
        "last_successful_export": "2026-12-13T10:00:00+00:00",
        "status": "running",
        "started_at": "2026-12-13T09:00:00+00:00",
        "heartbeat_at": "2026-12-13T10:00:00+00:00",
        "updated_at": "2026-12-13T10:00:00+00:00"
    }

    try:
        storage.save_collector_metrics(metrics)

        result = storage.get_collector_metrics()

        assert result is not None
        assert result["total_collected"] == 100
        assert result["total_exported"] == 90
        assert result["total_failed"] == 5
        assert result["buffer_size"] == 10
        assert result["status"] == "running"

    finally:
        storage.close()


def test_metrics_are_shared_between_connections(tmp_path):
    db_path = tmp_path / "metrics.db"

    writer = SQLiteLogStorage(db_path)
    reader = SQLiteLogStorage(db_path)

    writer.initialize()
    reader.initialize()

    metrics = {
        "total_collected": 50,
        "total_exported": 40,
        "total_failed": 2,
        "total_dropped": 1,
        "buffer_size": 10,
        "last_successful_export": None,
        "status": "running",
        "started_at": "2026-12-13T09:00:00+00:00",
        "heartbeat_at": "2026-12-13T10:00:00+00:00",
        "updated_at": "2026-12-13T10:00:00+00:00"
    }

    try:
        writer.save_collector_metrics(metrics)

        result = reader.get_collector_metrics()

        assert result["total_collected"] == 50
        assert result["status"] == "running"

    finally:
        writer.close()
        reader.close()
