
import json
import sqlite3
from pathlib import Path
from typing import Any


class SQLiteLogStorage:

    def __init__(self, db_path: str | Path):
        self.db_path = (
            ":memory:" if str(db_path) == ":memory:" else Path(db_path)
        )
        self.connection: sqlite3.Connection | None = None

    def initialize(self) -> None:
        """Initialize the SQLite database and enable WAL mode."""

        if self.connection is not None:
            return

        if self.db_path != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.connection = sqlite3.connect(
            self.db_path,
            timeout=5.0
        )

        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("PRAGMA busy_timeout=5000")

        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS buffered_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                event_json TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)

        self.connection.commit()

    def _get_connection(self) -> sqlite3.Connection:
        if self.connection is None:
            raise RuntimeError("SQLite storage is not initialized")

        return self.connection

    def insert_event(self, event: dict[str, Any]) -> bool:
        """Persist an event. Return False if its ID already exists."""

        connection = self._get_connection()

        event_id = event.get("event_id")

        if not event_id:
            raise ValueError("Event must contain an event_id")

        event_json = json.dumps(event)

        with connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO buffered_events
                (event_id, event_json)
                VALUES (?, ?)
                """,
                (str(event_id), event_json)
            )

        return cursor.rowcount == 1

    def get_events(self, limit: int) -> list[dict[str, Any]]:
        """Retrieve pending events in insertion order."""

        if limit <= 0:
            raise ValueError("Batch size must be positive")

        connection = self._get_connection()

        rows = connection.execute(
            """
            SELECT event_json
            FROM buffered_events
            ORDER BY id ASC
            LIMIT ?
            """,
            (limit,)
        ).fetchall()

        return [json.loads(row[0]) for row in rows]

    def delete_events(self, event_ids: set[str]) -> int:
        """Delete successfully acknowledged events."""

        if not event_ids:
            return 0

        connection = self._get_connection()
        ids = list(event_ids)

        placeholders = ",".join("?" for _ in ids)

        with connection:
            cursor = connection.execute(
                f"""
                DELETE FROM buffered_events
                WHERE event_id IN ({placeholders})
                """,
                ids
            )

        return cursor.rowcount

    def count_events(self) -> int:
        """Return the number of pending events."""

        connection = self._get_connection()

        result = connection.execute(
            "SELECT COUNT(*) FROM buffered_events"
        ).fetchone()

        return result[0]

    def close(self) -> None:
        """Close the SQLite connection."""

        if self.connection is not None:
            self.connection.close()
            self.connection = None
