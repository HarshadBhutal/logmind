from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ingestion.schemas import LogLevel

SortOrder = Literal["asc", "desc"]


class LogQueryParams(BaseModel):
    """
    Validated query parameters for searching logs in Elasticsearch.
    """

    model_config = ConfigDict(str_strip_whitespace=True)

    level: LogLevel | None = None
    service: str | None = Field(default=None, min_length=1, max_length=128)
    environment: str | None = Field(default=None, min_length=1, max_length=64)
    request_id: str | None = Field(default=None, min_length=1, max_length=128)
    trace_id: str | None = Field(default=None, min_length=1, max_length=128)

    start_time: datetime | None = None
    end_time: datetime | None = None

    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=200)
    sort: SortOrder = "desc"

    @field_validator("start_time", "end_time")
    @classmethod
    def validate_timezone(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None

        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Timestamp must include timezone information (e.g. 'Z' or '+00:00')")

        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_time_range(self) -> "LogQueryParams":
        if self.start_time and self.end_time and self.start_time > self.end_time:
            raise ValueError("start_time must be earlier than or equal to end_time")

        return self


class LogRecord(BaseModel):
    """
    A single log entry returned from Elasticsearch.
    """

    event_id: UUID | str | None = None
    timestamp: datetime
    level: LogLevel
    message: str
    service: str
    environment: str | None = None
    source: str | None = None
    request_id: str | None = None
    trace_id: str | None = None
    span_id: str | None = None
    host: str | None = None
    attributes: dict[str, Any] = Field(default_factory=dict)


class LogQueryResponse(BaseModel):
    """
    Paginated log search response.
    """

    items: list[LogRecord]
    total: int
    page: int
    page_size: int
    total_pages: int