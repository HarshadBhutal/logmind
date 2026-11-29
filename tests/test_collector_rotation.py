
import asyncio
import pytest

from collector.reader import FileReader


@pytest.mark.anyio
async def test_reader_detects_file_truncation(tmp_path, monkeypatch):
    log_file = tmp_path / "app.log"
    log_file.write_text("First log line\n", encoding="utf-8")

    monkeypatch.setattr(
        "collector.reader.settings.READ_FROM_START",
        True
    )
    monkeypatch.setattr(
        "collector.reader.settings.POLL_INTERVAL",
        0.01
    )

    reader = FileReader(log_file)
    lines = reader.read_lines()

    try:
        first = await anext(lines)
        assert first == "First log line"

        log_file.write_text("New log line\n", encoding="utf-8")

        second = await asyncio.wait_for(anext(lines), timeout=2)

        assert second == "New log line"

    finally:
        await lines.aclose()


@pytest.mark.anyio
async def test_reader_detects_file_replacement(tmp_path, monkeypatch):
    log_file = tmp_path / "app.log"
    rotated_file = tmp_path / "app.log.1"

    log_file.write_text("Original log\n", encoding="utf-8")

    monkeypatch.setattr(
        "collector.reader.settings.READ_FROM_START",
        True
    )
    monkeypatch.setattr(
        "collector.reader.settings.POLL_INTERVAL",
        0.01
    )

    reader = FileReader(log_file)
    lines = reader.read_lines()

    try:
        first = await anext(lines)
        assert first == "Original log"

        log_file.rename(rotated_file)
        log_file.write_text("Replacement log\n", encoding="utf-8")

        second = await asyncio.wait_for(anext(lines), timeout=2)

        assert second == "Replacement log"

    finally:
        await lines.aclose()



@pytest.mark.anyio
async def test_reader_clears_pending_data_after_rotation(
    tmp_path,
    monkeypatch
):
    log_file = tmp_path / "app.log"
    rotated_file = tmp_path / "app.log.1"

    log_file.write_bytes(b"Old incomplete")

    monkeypatch.setattr(
        "collector.reader.settings.READ_FROM_START",
        True
    )
    monkeypatch.setattr(
        "collector.reader.settings.POLL_INTERVAL",
        0.01
    )

    reader = FileReader(log_file)
    lines = reader.read_lines()

    try:
        # Start the generator so it reads the existing file.
        task = asyncio.create_task(anext(lines))

        # Allow the reader to process the incomplete data.
        for _ in range(100):
            if reader.pending == b"Old incomplete":
                break
            await asyncio.sleep(0.01)

        assert reader.pending == b"Old incomplete"

        # Rotate and replace the file.
        log_file.rename(rotated_file)
        log_file.write_bytes(b"New complete line\n")

        result = await asyncio.wait_for(task, timeout=2)

        assert result == "New complete line"
        assert reader.pending == b""

    finally:
        await lines.aclose()
