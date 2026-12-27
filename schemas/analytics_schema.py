from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ingestion.schemas import LogLevel

# Supported intervals for time-based aggregations.
# "hourly" and "daily" are normalized to ES calendar intervals "1h" and "1d".
AnalyticsInterval = Literal["5m", "15m", "30m", "1h", "6h", "1d", "hourly", "daily"]

SEVERITY_LEVELS: tuple[LogLevel, ...] = (
    "TRACE",
    "DEBUG",
    "INFO",
    "WARNING",
    "ERROR",
    "CRITICAL",
)


def normalize_interval(interval: AnalyticsInterval) -> str:
    """Map friendly interval aliases to Elasticsearch date_histogram intervals."""
    mapping: dict[str, str] = {
        "hourly": "1h",
        "daily": "1d",
    }
    return mapping.get(interval, interval)


class AnalyticsFilterParams(BaseModel):
    """Shared validated filter parameters for analytics queries."""

    model_config = ConfigDict(str_strip_whitespace=True)

    service: str | None = Field(default=None, min_length=1, max_length=128)
    environment: str | None = Field(default=None, min_length=1, max_length=64)
    severity: LogLevel | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None

    @field_validator("start_time", "end_time")
    @classmethod
    def validate_timezone(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(
                "Timestamp must include timezone information (e.g. 'Z' or '+00:00')"
            )
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_time_range(self) -> "AnalyticsFilterParams":
        if self.start_time and self.end_time and self.start_time > self.end_time:
            raise ValueError("start_time must be earlier than or equal to end_time")
        return self


class TimeSeriesParams(AnalyticsFilterParams):
    interval: AnalyticsInterval = "1h"


class ServiceAnalyticsParams(AnalyticsFilterParams):
    top_n: int = Field(default=10, ge=1, le=100)


class AppliedFilters(BaseModel):
    """Echo of the filters applied to an analytics response."""

    service: str | None = None
    environment: str | None = None
    severity: LogLevel | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None


class LogSummaryResponse(BaseModel):
    total_logs: int
    error_count: int
    critical_count: int
    error_rate: float  # (error_count + critical_count) / total_logs, 0.0 if empty
    by_severity: dict[LogLevel, int]
    by_service: dict[str, int]
    filters: AppliedFilters


class TimeSeriesPoint(BaseModel):
    timestamp: datetime
    total_logs: int
    error_count: int
    critical_count: int
    by_severity: dict[LogLevel, int]
    volume_change: int = 0
    percent_change: float | None = None


class TimeSeriesResponse(BaseModel):
    interval: str
    total_logs: int
    buckets: list[TimeSeriesPoint]
    filters: AppliedFilters


class ServiceStatsItem(BaseModel):
    service: str
    total_logs: int
    error_count: int
    critical_count: int
    error_rate: float
    share_of_total: float
    by_severity: dict[LogLevel, int]


class ServiceComparisonResponse(BaseModel):
    total_logs: int
    services: list[ServiceStatsItem]
    top_error_services: list[ServiceStatsItem]
    filters: AppliedFilters


class ServiceDetailResponse(BaseModel):
    service: str
    total_logs: int
    error_count: int
    critical_count: int
    error_rate: float
    by_severity: dict[LogLevel, int]
    interval: str
    timeseries: list[TimeSeriesPoint]
    filters: AppliedFilters