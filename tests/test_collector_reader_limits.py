
import pytest

from collector.reader import FileReader


def test_reader_accepts_line_within_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "collector.reader.settings.MAX_LINE_SIZE",
        20
    )

    reader = FileReader(tmp_path / "app.log")

    result = reader._process_data(b"Normal log line\n")

    assert result == ["Normal log line"]


def test_reader_discards_oversized_line(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "collector.reader.settings.MAX_LINE_SIZE",
        10
    )

    reader = FileReader(tmp_path / "app.log")

    result = reader._process_data(
        b"This line is too large\n"
    )

    assert result == []
    assert reader.pending == b""
    assert reader._discarding_oversized_line is False


def test_reader_recovers_after_oversized_line(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "collector.reader.settings.MAX_LINE_SIZE",
        10
    )

    reader = FileReader(tmp_path / "app.log")

    result = reader._process_data(
        b"This line is too large\nValid\n"
    )

    assert result == ["Valid"]
    assert reader.pending == b""


def test_reader_discards_oversized_line_across_chunks(
    tmp_path,
    monkeypatch
):
    monkeypatch.setattr(
        "collector.reader.settings.MAX_LINE_SIZE",
        10
    )

    reader = FileReader(tmp_path / "app.log")

    # First chunk: line is incomplete but within the limit.
    result1 = reader._process_data(b"12345678")
    assert result1 == []

    # Second chunk: line exceeds the limit.
    result2 = reader._process_data(b"90123456")
    assert result2 == []
    assert reader._discarding_oversized_line is True

    # Third chunk: oversized line ends, followed by a valid line.
    result3 = reader._process_data(b"\nValid\n")

    assert result3 == ["Valid"]
    assert reader.pending == b""
    assert reader._discarding_oversized_line is False
