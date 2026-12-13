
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
            timeout=5.0,
            check_same_thread=False
        )

        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("PRAGMA busy_timeout=5000")

        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS collector_metrics (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                total_collected INTEGER NOT NULL DEFAULT 0,
                total_exported INTEGER NOT NULL DEFAULT 0,
                total_failed INTEGER NOT NULL DEFAULT 0,
                total_dropped INTEGER NOT NULL DEFAULT 0,
                buffer_size INTEGER NOT NULL DEFAULT 0,
                last_successful_export TEXT,
                status TEXT NOT NULL DEFAULT 'stopped',
                started_at TEXT,
                heartbeat_at TEXT,
                updated_at TEXT NOT NULL
            )
        """)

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

    def save_collector_metrics(self, metrics: dict) -> None:
        connection = self._get_connection()

        with connection:
            connection.execute(
                """
                INSERT INTO collector_metrics (
                    id,
                    total_collected,
                    total_exported,
                    total_failed,
                    total_dropped,
                    buffer_size,
                    last_successful_export,
                    status,
                    started_at,
                    heartbeat_at,
                    updated_at
                )
                VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    total_collected = excluded.total_collected,
                    total_exported = excluded.total_exported,
                    total_failed = excluded.total_failed,
                    total_dropped = excluded.total_dropped,
                    buffer_size = excluded.buffer_size,
                    last_successful_export = excluded.last_successful_export,
                    status = excluded.status,
                    started_at = excluded.started_at,
                    heartbeat_at = excluded.heartbeat_at,
                    updated_at = excluded.updated_at
                """,
                (
                    metrics["total_collected"],
                    metrics["total_exported"],
                    metrics["total_failed"],
                    metrics["total_dropped"],
                    metrics["buffer_size"],
                    metrics["last_successful_export"],
                    metrics["status"],
                    metrics["started_at"],
                    metrics["heartbeat_at"],
                    metrics["updated_at"]
                )
            )

    def get_collector_metrics(self) -> dict | None:
        connection = self._get_connection()

        connection.row_factory = sqlite3.Row

        row = connection.execute(
            """
            SELECT *
            FROM collector_metrics
            WHERE id = 1
            """
        ).fetchone()

        return dict(row) if row else None        

    def contains_event(self, event_id: str) -> bool:
        connection = self._get_connection()

        result = connection.execute(
            "SELECT 1 FROM buffered_events WHERE event_id = ?",
            (str(event_id),)
        ).fetchone()

        return result is not None