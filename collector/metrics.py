
from datetime import datetime, timezone


class CollectorMetrics:
    def __init__(self):
        self.total_collected = 0
        self.total_exported = 0
        self.total_failed = 0
        self.total_dropped = 0
        self.last_successful_export: datetime | None = None

    def _validate_count(self, count: int) -> None:
        if count < 0:
            raise ValueError("Count cannot be negative")
    
    def record_collected(self, count: int = 1) -> None:
        self._validate_count(count)
        self.total_collected += count

    def record_exported(self, count: int) -> None:
        self._validate_count(count)
        self.total_exported += count

        if count > 0:
            self.last_successful_export = datetime.now(timezone.utc)

    def record_failed(self, count: int) -> None:
        self._validate_count(count)
        self.total_failed += count

    def record_dropped(self, count: int = 1) -> None:
        self._validate_count(count)
        self.total_dropped += count

    def get_snapshot(self, buffer_size: int) -> dict:
        return {
            "total_collected": self.total_collected,
            "total_exported": self.total_exported,
            "total_failed": self.total_failed,
            "total_dropped": self.total_dropped,
            "buffer_size": buffer_size,
            "last_successful_export": (
                self.last_successful_export.isoformat()
                if self.last_successful_export
                else None
            ),
        }
