from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

AnomalyType = Literal[
    "VOLUME_SPIKE",
    "VOLUME_DROP",
    "ERROR_SPIKE",
    "CRITICAL_SPIKE",
    "SEVERITY_SHIFT",
]

AnomalySeverity = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
AnomalyStatus = Literal["ACTIVE", "RESOLVED"]
BaselineMethod = Literal["mean_std", "median_mad"]
AnomalySortBy = Literal[
    "last_detected",
    "first_detected",
    "severity_rank",
    "occurrence_count",
]
SortOrder = Literal["asc", "desc"]

SEVERITY_RANK: dict[AnomalySeverity, int] = {
    "LOW": 1,
    "MEDIUM": 2,
    "HIGH": 3,
    "CRITICAL": 4,
}


def _validate_tz_aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None

    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(
            "Timestamp must include timezone information (e.g. 'Z' or '+00:00')"
        )

    return value.astimezone(timezone.utc)


class AnomalyQueryParams(BaseModel):
    """
    Validated query parameters for retrieving detected anomalies.
    """

    model_config = ConfigDict(str_strip_whitespace=True)

    service: str | None = Field(default=None, min_length=1, max_length=128)
    environment: str | None = Field(default=None, min_length=1, max_length=64)
    severity: AnomalySeverity | None = None
    anomaly_type: AnomalyType | None = None
    status: AnomalyStatus | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None

    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=200)
    sort_by: AnomalySortBy = "last_detected"
    sort_order: SortOrder = "desc"

    @field_validator("start_time", "end_time")
    @classmethod
    def validate_timezone(cls, value: datetime | None) -> datetime | None:
        return _validate_tz_aware(value)

    @model_validator(mode="after")
    def validate_time_range(self) -> "AnomalyQueryParams":
        if self.start_time and self.end_time and self.start_time > self.end_time:
            raise ValueError("start_time must be earlier than or equal to end_time")

        return self


class AnomalyRecord(BaseModel):
    """
    A single detected anomaly stored in Elasticsearch.
    """

    anomaly_id: str
    anomaly_type: AnomalyType
    severity: AnomalySeverity
    severity_rank: int
    status: AnomalyStatus = "ACTIVE"
    service: str
    environment: str
    affected_services: list[str] = Field(default_factory=list)
    first_detected: datetime
    last_detected: datetime
    occurrence_count: int = 1
    window_start: datetime
    window_end: datetime
    window_minutes: int
    metrics: dict[str, Any] = Field(default_factory=dict)
    description: str


class AnomalyQueryResponse(BaseModel):
    """
    Paginated anomaly query response.
    """

    items: list[AnomalyRecord]
    total: int
    page: int
    page_size: int
    total_pages: int


class AnomalyDetectionRequest(BaseModel):
    """
    Optional overrides for triggering an on-demand anomaly detection run.
    """

    model_config = ConfigDict(str_strip_whitespace=True)

    reference_time: datetime | None = None
    window_minutes: int | None = Field(default=None, ge=1, le=1440)
    baseline_windows: int | None = Field(default=None, ge=3, le=168)
    baseline_method: BaselineMethod | None = None
    sensitivity: float | None = Field(default=None, gt=0.1, le=5.0)
    service: str | None = Field(default=None, min_length=1, max_length=128)
    environment: str | None = Field(default=None, min_length=1, max_length=64)

    @field_validator("reference_time")
    @classmethod
    def validate_timezone(cls, value: datetime | None) -> datetime | None:
        return _validate_tz_aware(value)


class AnomalyDetectionResponse(BaseModel):
    """
    Summary of a completed anomaly detection run.
    """

    window_start: datetime
    window_end: datetime
    window_minutes: int
    baseline_windows: int
    baseline_method: BaselineMethod
    services_evaluated: int
    anomalies_detected: int
    anomalies_created: int
    anomalies_updated: int
    anomalies: list[AnomalyRecord] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)