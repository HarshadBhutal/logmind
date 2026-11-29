
import asyncio
import os
from pathlib import Path
from collections.abc import AsyncIterator
from collections import deque
from collector.config import settings


class FileReader:
    def __init__(self, file_path: Path | None = None):
        self.file_path = file_path or settings.LOG_FILE_PATH
        self.offset = 0
        self.pending = b""
        self._initialized = False
        self._file_identity: tuple[int, int] | None = None
        self._discarding_oversized_line = False
        self._max_line_size = settings.MAX_LINE_SIZE
        self._ready_lines: deque[str] = deque()
    

    async def read_lines(self) -> AsyncIterator[str]:
        while True:
            # Yield previously processed lines first.
            lines_yielded = 0

            while (
                self._ready_lines
                and lines_yielded < settings.MAX_LINES_PER_CYCLE
            ):
                yield self._ready_lines.popleft()
                lines_yielded += 1

            # If the cycle limit is reached, wait before processing more.
            if lines_yielded >= settings.MAX_LINES_PER_CYCLE:
                await asyncio.sleep(settings.POLL_INTERVAL)
                continue

            if not self.file_path.exists():
                await asyncio.sleep(settings.POLL_INTERVAL)
                continue

            try:
                with self.file_path.open("rb") as file:
                    file_stat = os.fstat(file.fileno())

                    current_identity = (
                        file_stat.st_dev,
                        file_stat.st_ino
                    )

                    # First-time initialization.
                    if not self._initialized:
                        self._file_identity = current_identity

                        if not settings.READ_FROM_START:
                            self.offset = file_stat.st_size

                        self._initialized = True

                    # Detect file replacement.
                    elif current_identity != self._file_identity:
                        self._file_identity = current_identity
                        self.offset = 0
                        self.pending = b""
                        self._discarding_oversized_line = False
                        self._ready_lines.clear()

                    # Detect file truncation.
                    elif file_stat.st_size < self.offset:
                        self.offset = 0
                        self.pending = b""
                        self._discarding_oversized_line = False
                        self._ready_lines.clear()

                    file.seek(self.offset)

                    # Read only one chunk per cycle.
                    data = file.read(8192)

                    self.offset = file.tell()

                    if data:
                        self._ready_lines.extend(
                            self._process_data(data)
                        )

            except FileNotFoundError:
                await asyncio.sleep(settings.POLL_INTERVAL)
                continue

            await asyncio.sleep(settings.POLL_INTERVAL)



    def _process_data(self, data: bytes) -> list[str]:
        """Process incoming bytes and return complete, valid log lines."""
        completed_lines = []

        chunks = data.split(b"\n")

        for index, chunk in enumerate(chunks):
            is_complete_line = index < len(chunks) - 1

            if self._discarding_oversized_line:
                if is_complete_line:
                    self._discarding_oversized_line = False
                continue

            if len(self.pending) + len(chunk) > self._max_line_size:
                self.pending = b""

                if not is_complete_line:
                    self._discarding_oversized_line = True

                continue

            self.pending += chunk

            if is_complete_line:
                line = self.pending.rstrip(b"\r").decode(
                    "utf-8",
                    errors="replace"
                )

                if line:
                    completed_lines.append(line)

                self.pending = b""

        return completed_lines
