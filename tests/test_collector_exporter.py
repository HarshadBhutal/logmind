
import httpx
import pytest

from collector.exporter import LogExporter
from unittest.mock import AsyncMock

@pytest.mark.anyio
async def test_successful_batch_delivery(monkeypatch):

    exporter = LogExporter()

    async def mock_post(url, json):
        return httpx.Response(
            200,
            json={
                "accepted": 1,
                "failed": 0,
                "failed_ids": [],
                "errors": []
            },
            request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(exporter.client, "post", mock_post)

    try:
        result = await exporter.send_batch([
            {"event_id": "test-event-1", "level": "INFO", "message": "Test"}
        ])

        assert result == set()

    finally:
        await exporter.close()


@pytest.mark.anyio
async def test_failed_batch_delivery(monkeypatch):

    exporter = LogExporter()

    async def mock_post(url, json):
        return httpx.Response(
            503,
            request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(exporter.client, "post", mock_post)

    try:
        result = await exporter.send_batch([
            {"event_id": "test-event-1", "level": "ERROR", "message": "Database failure"}
        ])

        assert result is None

    finally:
        await exporter.close()


@pytest.mark.anyio
async def test_empty_batch():

    exporter = LogExporter()

    try:
        result = await exporter.send_batch([])

        assert result == set()

    finally:
        await exporter.close()

@pytest.mark.anyio
async def test_batch_delivery_retries_after_failure(monkeypatch):
    exporter = LogExporter()
    attempts = 0

    async def mock_post(url, json):
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            return httpx.Response(
                503,
                request=httpx.Request("POST", url)
            )

        return httpx.Response(
            200,
            json={
                "accepted": 1,
                "failed": 0,
                "failed_ids": [],
                "errors": []
            },
            request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(exporter.client, "post", mock_post)
    monkeypatch.setattr(
        "collector.exporter.asyncio.sleep",
        AsyncMock()
    )

    try:
        result = await exporter.send_batch([
            {"event_id": "test-event-1", "level": "INFO", "message": "Test"}
        ])

        assert result == set()
        assert attempts == 2

    finally:
        await exporter.close()


@pytest.mark.anyio
async def test_batch_delivery_retries_after_failure(monkeypatch):
    exporter = LogExporter()
    attempts = 0

    async def mock_post(url, json):
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            return httpx.Response(
                503,
                request=httpx.Request("POST", url)
            )

        return httpx.Response(
            200,
            json={
                "accepted": 1,
                "failed": 0,
                "failed_ids": [],
                "errors": []
            },
            request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(exporter.client, "post", mock_post)
    monkeypatch.setattr(
        "collector.exporter.asyncio.sleep",
        AsyncMock()
    )

    try:
        result = await exporter.send_batch([
            {
                "event_id": "test-event-1",
                "level": "INFO",
                "message": "Test"
            }
        ])

        assert result == set()
        assert attempts == 2

    finally:
        await exporter.close()

@pytest.mark.anyio
async def test_partial_batch_failure(monkeypatch):
    exporter = LogExporter()

    async def mock_post(url, json):
        return httpx.Response(
            200,
            json={
                "accepted": 1,
                "failed": 1,
                "failed_ids": ["event-2"],
                "errors": []
            },
            request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(exporter.client, "post", mock_post)

    events = [
        {"event_id": "event-1", "level": "INFO", "message": "First"},
        {"event_id": "event-2", "level": "ERROR", "message": "Second"}
    ]

    try:
        result = await exporter.send_batch(events)

        assert result == {"event-2"}

    finally:
        await exporter.close()