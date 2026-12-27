from datetime import datetime, timezone

from collector.storage import SQLiteLogStorage
from logger import get_logger

logger = get_logger(__name__)

HEARTBEAT_TIMEOUT_SECONDS = 15


def get_collector_health(storage: SQLiteLogStorage) -> dict:
    metrics = storage.get_collector_metrics()

    if metrics is None:
        logger.warning("Collector health metrics unavailable")
        return {
            "status": "unavailable",
            "collector": None
        }

    if metrics["status"] == "stopped":
        status = "stopped"

    else:
        heartbeat = metrics["heartbeat_at"]

        if heartbeat is None:
            status = "unhealthy"
        else:
            heartbeat_time = datetime.fromisoformat(heartbeat)

            if heartbeat_time.tzinfo is None:
                heartbeat_time = heartbeat_time.replace(
                    tzinfo=timezone.utc
                )

            now = datetime.now(timezone.utc)

            heartbeat_age = (
                now - heartbeat_time
            ).total_seconds()

            status = (
                "healthy"
                if 0 <= heartbeat_age <= HEARTBEAT_TIMEOUT_SECONDS
                else "unhealthy"
            )

    logger.info(
        "Collector health evaluated",
        extra={
            "collector_status": status,
            "buffer_size": metrics["buffer_size"],
            "total_failed": metrics["total_failed"],
            "total_dropped": metrics["total_dropped"],
        },
    )

    return {
        "status": status,
        "collector": {
            "total_collected": metrics["total_collected"],
            "total_exported": metrics["total_exported"],
            "total_failed": metrics["total_failed"],
            "total_dropped": metrics["total_dropped"],
            "buffer_size": metrics["buffer_size"],
            "last_successful_export": (
                metrics["last_successful_export"]
            ),
            "heartbeat_at": metrics["heartbeat_at"]
        }
    }