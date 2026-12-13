
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from collector.storage import SQLiteLogStorage
from controllers.collector_controller import router


@pytest.fixture
def storage(tmp_path):
    db = SQLiteLogStorage(tmp_path / "health_test.db")
    db.initialize()

    yield db

    db.close()


@pytest.fixture
def client(storage):
    app = FastAPI()
    app.state.collector_storage = storage
    app.include_router(router)

    return TestClient(app)


def save_metrics(storage, status="running", heartbeat=None):
    now = datetime.now(timezone.utc)

    metrics = {
        "total_collected": 100,
        "total_exported": 90,
        "total_failed": 5,
        "total_dropped": 2,
        "buffer_size": 8,
        "last_successful_export": now.isoformat(),
        "status": status,
        "started_at": now.isoformat(),
        "heartbeat_at": (
            heartbeat.isoformat() if heartbeat else now.isoformat()
        ),
        "updated_at": now.isoformat(),
    }

    storage.save_collector_metrics(metrics)


def test_healthy_collector(client, storage):
    save_metrics(storage)

    response = client.get("/api/v1/collector/health")

    assert response.status_code == 200

    data = response.json()

    assert data["status"] == "healthy"
    assert data["collector"]["total_collected"] == 100
    assert data["collector"]["total_exported"] == 90
    assert data["collector"]["buffer_size"] == 8


def test_unhealthy_collector_with_stale_heartbeat(client, storage):
    old_heartbeat = datetime.now(timezone.utc) - timedelta(seconds=30)

    save_metrics(
        storage,
        status="running",
        heartbeat=old_heartbeat
    )

    response = client.get("/api/v1/collector/health")

    assert response.status_code == 200
    assert response.json()["status"] == "unhealthy"


def test_stopped_collector(client, storage):
    save_metrics(storage, status="stopped")

    response = client.get("/api/v1/collector/health")

    assert response.status_code == 200
    assert response.json()["status"] == "stopped"


def test_unavailable_collector(client):
    response = client.get("/api/v1/collector/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "unavailable",
        "collector": None
    }


def test_healthy_collector_returns_all_metrics(client, storage):
    save_metrics(storage)

    response = client.get("/api/v1/collector/health")

    collector = response.json()["collector"]

    assert collector["total_collected"] == 100
    assert collector["total_exported"] == 90
    assert collector["total_failed"] == 5
    assert collector["total_dropped"] == 2
    assert collector["buffer_size"] == 8
    assert collector["heartbeat_at"] is not None
    assert collector["last_successful_export"] is not None

def test_healthy_collector(client, storage):
    save_metrics(storage)

    response = client.get("/api/v1/collector/health")

    print("STATUS:", response.status_code)
    print("RESPONSE:", response.text)

    assert response.status_code == 200