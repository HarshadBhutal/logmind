
import asyncio
import pytest
from unittest.mock import AsyncMock

from collector.main import LogCollector
from collector.storage import SQLiteLogStorage


async def run_collector_with_shutdown(collector):
    task = asyncio.create_task(collector.start())

    while not collector.running:
        await asyncio.sleep(0.01)

    await collector.stop()
    await task

@pytest.mark.anyio
@pytest.mark.parametrize(
    "task_name",
    ["collect_logs", "export_logs", "_heartbeat_loop"]
)
async def test_background_task_failure_triggers_shutdown(
    tmp_path,
    monkeypatch,
    task_name
):
    storage = SQLiteLogStorage(tmp_path / "failure.db")
    collector = LogCollector(buffer_storage=storage)

    async def failing_task():
        raise RuntimeError("Simulated background task failure")

    monkeypatch.setattr(
        collector,
        task_name,
        failing_task
    )

    monkeypatch.setattr(
        collector,
        "flush_buffer",
        AsyncMock()
    )

    monkeypatch.setattr(
        collector.exporter,
        "close",
        AsyncMock()
    )

    try:
        await asyncio.wait_for(
            collector.start(),
            timeout=5
        )

        assert collector.running is False

        metrics = SQLiteLogStorage(tmp_path / "failure.db")
        metrics.initialize()

        try:
            assert (
                metrics.get_collector_metrics()["status"]
                == "stopped"
            )
        finally:
            metrics.close()

    finally:
        if collector.running:
            await collector.stop()
        collector.buffer.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "task_name",
    ["collect_logs", "export_logs", "_heartbeat_loop"]
)
async def test_background_task_normal_exit_triggers_shutdown(
    tmp_path,
    monkeypatch,
    task_name
):
    storage = SQLiteLogStorage(tmp_path / "normal-exit.db")
    collector = LogCollector(buffer_storage=storage)

    async def completed_task():
        return None

    monkeypatch.setattr(
        collector,
        task_name,
        completed_task
    )

    monkeypatch.setattr(
        collector,
        "flush_buffer",
        AsyncMock()
    )

    monkeypatch.setattr(
        collector.exporter,
        "close",
        AsyncMock()
    )

    try:
        await asyncio.wait_for(
            collector.start(),
            timeout=5
        )

        assert collector.running is False

    finally:
        if collector.running:
            await collector.stop()
        collector.buffer.close()



@pytest.mark.anyio
async def test_storage_closes_when_exporter_close_fails(
    tmp_path,
    monkeypatch
):
    storage = SQLiteLogStorage(tmp_path / "cleanup.db")
    collector = LogCollector(buffer_storage=storage)

    async def failing_close():
        raise RuntimeError("Exporter close failed")

    monkeypatch.setattr(
        collector.exporter,
        "close",
        failing_close
    )

    monkeypatch.setattr(
        collector,
        "flush_buffer",
        AsyncMock()
    )

    await asyncio.wait_for(
        run_collector_with_shutdown(collector),
        timeout=5
    )

    assert collector.storage.connection is None
