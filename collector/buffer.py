
from typing import Any

from collector.storage import SQLiteLogStorage


class LogBuffer:

    def __init__(
        self,
        capacity: int,
        storage: SQLiteLogStorage | None = None
    ):
        if capacity <= 0:
            raise ValueError("Buffer capacity must be positive")

        self.capacity = capacity
        self.storage = storage or SQLiteLogStorage(":memory:")
        self.storage.initialize()
        self.dropped = 0

    def add(self, event: dict[str, Any]) -> bool:
        event_id = event.get("event_id")

        if not event_id:
            raise ValueError("Event must contain an event_id")

        # Ignore duplicates without counting them as dropped.
        if self.storage.contains_event(event_id):
            return False

        # Only count genuinely new events as dropped.
        if self.storage.count_events() >= self.capacity:
            self.dropped += 1
            return False

        return self.storage.insert_event(event)

    def peek_batch(self, batch_size: int) -> list[dict[str, Any]]:
        """Retrieve the oldest pending events."""

        if batch_size <= 0:
            raise ValueError("Batch size must be positive")

        return self.storage.get_events(batch_size)

    def acknowledge(self, count: int) -> None:
        """Remove the oldest successfully delivered events."""

        current_size = self.size

        if count < 0 or count > current_size:
            raise ValueError("Invalid acknowledgement count")

        if count == 0:
            return

        events = self.storage.get_events(count)
        event_ids = {
            str(event["event_id"])
            for event in events
        }

        deleted = self.storage.delete_events(event_ids)

        if deleted != count:
            raise RuntimeError("Buffer acknowledgement was incomplete")

    def acknowledge_ids(self, event_ids: set[str]) -> int:
        """Remove successfully delivered events by their IDs."""

        return self.storage.delete_events(
            {str(event_id) for event_id in event_ids}
        )

    @property
    def size(self) -> int:
        return self.storage.count_events()

    def close(self) -> None:
        """Close the underlying SQLite storage."""

        self.storage.close()
