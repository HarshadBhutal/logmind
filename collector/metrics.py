
from datetime import datetime, timezone


from datetime import datetime, timezone


class CollectorMetrics:
    def __init__(self, initial_data: dict | None = None):
        initial_data = initial_data or {}

        self.total_collected = initial_data.get("total_collected", 0)
        self.total_exported = initial_data.get("total_exported", 0)
        self.total_failed = initial_data.get("total_failed", 0)
        self.total_dropped = initial_data.get("total_dropped", 0)

        last_export = initial_data.get("last_successful_export")

        self.last_successful_export = (
            datetime.fromisoformat(last_export)
            if last_export
            else None
        )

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
