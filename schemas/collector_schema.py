from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class CollectorMetricsResponse(BaseModel):
    total_collected: int
    total_exported: int
    total_failed: int
    total_dropped: int
    buffer_size: int

    last_successful_export: datetime | None
    heartbeat_at: datetime | None


class CollectorHealthResponse(BaseModel):
    status: Literal[
        "healthy",
        "unhealthy",
        "stopped",
        "unavailable"
    ]

    collector: CollectorMetricsResponse | None