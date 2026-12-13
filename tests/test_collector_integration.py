
import asyncio

import httpx
import pytest

from collector.buffer import LogBuffer
from collector.exporter import LogExporter
from collector.parser import LogParser
from collector.reader import FileReader


@pytest.mark.anyio
async def test_complete_collector_pipeline(tmp_path, monkeypatch):
    # Create a temporary log file.
    log_file = tmp_path / "app.log"
    log_file.write_text(
        "2026-11-24 10:30:00 INFO Application started\n",
        encoding="utf-8"
    )

    # Read existing log lines during this test.
    monkeypatch.setattr(
        "collector.reader.settings.READ_FROM_START",
        True
    )

    # Initialize collector components.
    reader = FileReader(log_file)
    parser = LogParser()
    buffer = LogBuffer(capacity=100)
    exporter = LogExporter()

    received_payloads = []

    async def mock_post(url, json):
        received_payloads.append(json)

        return httpx.Response(
            200,
            json={
                "accepted": len(json["events"]),
                "failed": 0,
                "failed_ids": [],
                "errors": []
            },
            request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(exporter.client, "post", mock_post)

    try:
        # Read and parse a log line.
        lines = reader.read_lines()

        raw_line = await anext(lines)
        event = parser.parse(raw_line)

        assert event is not None

        # Add event to the buffer.
        assert buffer.add(event)

        # Export the buffered event.
        batch = buffer.peek_batch(10)
        success = await exporter.send_batch(batch)

        assert success == set()

        # Acknowledge successful delivery.
        buffer.acknowledge(len(batch))

        # Verify the entire pipeline.
        assert len(received_payloads) == 1
        assert received_payloads[0]["events"][0]["level"] == "INFO"
        assert received_payloads[0]["events"][0]["message"] == "Application started"
        assert buffer.size == 0

        await lines.aclose()

    finally:
        await exporter.close()

import asyncio
import pytest

from collector.main import LogCollector
from collector.storage import SQLiteLogStorage


@pytest.mark.anyio
async def test_collector_start_and_shutdown_lifecycle(tmp_path, monkeypatch):
    storage = SQLiteLogStorage(tmp_path / "lifecycle.db")
    collector = LogCollector(buffer_storage=storage)

    async def fake_collect_logs():
        while collector.running:
            await asyncio.sleep(0.01)

    async def fake_send_batch(events):
        return set()

    monkeypatch.setattr(
        collector,
        "collect_logs",
        fake_collect_logs
    )

    monkeypatch.setattr(
        collector.exporter,
        "send_batch",
        fake_send_batch
    )

    event = {
        "event_id": "lifecycle-event-1",
        "level": "INFO",
        "message": "Lifecycle test"
    }

    collector.buffer.add(event)

    try:
        task = asyncio.create_task(collector.start())

        # Wait until the collector starts.
        for _ in range(100):
            if collector.running:
                break
            await asyncio.sleep(0.01)

        assert collector.running is True

        await collector.stop()
        await asyncio.wait_for(task, timeout=5)

        metrics = SQLiteLogStorage(tmp_path / "lifecycle.db")
        metrics.initialize()

        try:
            saved_metrics = metrics.get_collector_metrics()

            assert saved_metrics["status"] == "stopped"
            assert metrics.count_events() == 0

        finally:
            metrics.close()

    finally:
        if collector.running:
            await collector.stop()

        await collector.exporter.close()
        collector.buffer.close()
