from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ingestion.schemas import LogLevel

SortOrder = Literal["asc", "desc"]
ErrorPatternSortBy = Literal["occurrence_count", "last_seen"]


class ErrorPatternQueryParams(BaseModel):
    """
    Validated query parameters for retrieving detected error patterns.
    """

    model_config = ConfigDict(str_strip_whitespace=True)

    service: str | None = Field(default=None, min_length=1, max_length=128)
    severity: LogLevel | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None

    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=200)
    sort_by: ErrorPatternSortBy = "occurrence_count"
    sort_order: SortOrder = "desc"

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
    def validate_time_range(self) -> "ErrorPatternQueryParams":
        if self.start_time and self.end_time and self.start_time > self.end_time:
            raise ValueError("start_time must be earlier than or equal to end_time")

        return self


class ErrorPatternRecord(BaseModel):
    """
    A single detected error pattern stored in Elasticsearch.
    """

    fingerprint: str
    normalized_message: str
    occurrence_count: int
    first_seen: datetime
    last_seen: datetime
    affected_services: list[str] = Field(default_factory=list)
    severity_distribution: dict[str, int] = Field(default_factory=dict)
    recent_samples: list[str] = Field(default_factory=list)


class ErrorPatternQueryResponse(BaseModel):
    """
    Paginated error pattern query response.
    """

    items: list[ErrorPatternRecord]
    total: int
    page: int
    page_size: int
    total_pages: int