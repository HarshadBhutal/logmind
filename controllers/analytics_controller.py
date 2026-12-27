from datetime import datetime

from elasticsearch.exceptions import (
    ApiError,
    ConnectionError as ESConnectionError,
    TransportError,
)
from fastapi import APIRouter, HTTPException, Path, Query, status
from fastapi.encoders import jsonable_encoder
from pydantic import ValidationError

from ingestion.schemas import LogLevel
from logger import get_logger
from schemas.analytics_schema import (
    AnalyticsFilterParams,
    AnalyticsInterval,
    LogSummaryResponse,
    ServiceAnalyticsParams,
    ServiceComparisonResponse,
    ServiceDetailResponse,
    TimeSeriesParams,
    TimeSeriesResponse,
)
from services.analytics_service import (
    get_log_summary,
    get_log_timeseries,
    get_service_comparison,
    get_service_detail,
)

logger = get_logger(__name__)

router = APIRouter(
    prefix="/api/v1/analytics",
    tags=["Analytics"],
)


def _handle_validation_error(exc: ValidationError) -> HTTPException:
    logger.warning(
        "Invalid analytics query parameters",
        extra={"error_count": len(exc.errors())},
    )
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        detail=jsonable_encoder(exc.errors()),
    )


def _handle_es_error() -> HTTPException:
    logger.exception("Elasticsearch analytics query failed")
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Analytics service is temporarily unavailable",
    )


def _handle_unexpected_error() -> HTTPException:
    logger.exception("Unexpected error during analytics query")
    return HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Internal server error during analytics query",
    )


@router.get(
    "/summary",
    response_model=LogSummaryResponse,
    status_code=status.HTTP_200_OK,
)
async def analytics_summary(
    service: str | None = Query(default=None, min_length=1, max_length=128),
    environment: str | None = Query(default=None, min_length=1, max_length=64),
    severity: LogLevel | None = Query(default=None, description="Filter by log severity/level"),
    start_time: datetime | None = Query(default=None, description="Inclusive start timestamp (ISO 8601 with timezone)"),
    end_time: datetime | None = Query(default=None, description="Inclusive end timestamp (ISO 8601 with timezone)"),
):
    try:
        params = AnalyticsFilterParams(
            service=service,
            environment=environment,
            severity=severity,
            start_time=start_time,
            end_time=end_time,
        )
    except ValidationError as exc:
        raise _handle_validation_error(exc)

    try:
        return await get_log_summary(params)
    except (ESConnectionError, ApiError, TransportError):
        raise _handle_es_error()
    except Exception:
        raise _handle_unexpected_error()


@router.get(
    "/timeseries",
    response_model=TimeSeriesResponse,
    status_code=status.HTTP_200_OK,
)
async def analytics_timeseries(
    interval: AnalyticsInterval = Query(default="1h", description="Bucket interval: 5m, 15m, 30m, 1h, 6h, 1d, hourly, daily"),
    service: str | None = Query(default=None, min_length=1, max_length=128),
    environment: str | None = Query(default=None, min_length=1, max_length=64),
    severity: LogLevel | None = Query(default=None),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
):
    try:
        params = TimeSeriesParams(
            interval=interval,
            service=service,
            environment=environment,
            severity=severity,
            start_time=start_time,
            end_time=end_time,
        )
    except ValidationError as exc:
        raise _handle_validation_error(exc)

    try:
        return await get_log_timeseries(params)
    except (ESConnectionError, ApiError, TransportError):
        raise _handle_es_error()
    except Exception:
        raise _handle_unexpected_error()


@router.get(
    "/services",
    response_model=ServiceComparisonResponse,
    status_code=status.HTTP_200_OK,
)
async def analytics_services(
    top_n: int = Query(default=10, ge=1, le=100, description="Number of top error-generating services to return"),
    environment: str | None = Query(default=None, min_length=1, max_length=64),
    severity: LogLevel | None = Query(default=None),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
):
    try:
        params = ServiceAnalyticsParams(
            top_n=top_n,
            environment=environment,
            severity=severity,
            start_time=start_time,
            end_time=end_time,
        )
    except ValidationError as exc:
        raise _handle_validation_error(exc)

    try:
        return await get_service_comparison(params)
    except (ESConnectionError, ApiError, TransportError):
        raise _handle_es_error()
    except Exception:
        raise _handle_unexpected_error()


@router.get(
    "/services/{service}",
    response_model=ServiceDetailResponse,
    status_code=status.HTTP_200_OK,
)
async def analytics_service_detail(
    service: str = Path(min_length=1, max_length=128),
    interval: AnalyticsInterval = Query(default="1h"),
    environment: str | None = Query(default=None, min_length=1, max_length=64),
    severity: LogLevel | None = Query(default=None),
    start_time: datetime | None = Query(default=None),
    end_time: datetime | None = Query(default=None),
):
    try:
        params = TimeSeriesParams(
            service=service,
            interval=interval,
            environment=environment,
            severity=severity,
            start_time=start_time,
            end_time=end_time,
        )
    except ValidationError as exc:
        raise _handle_validation_error(exc)

    try:
        return await get_service_detail(service, params)
    except (ESConnectionError, ApiError, TransportError):
        raise _handle_es_error()
    except Exception:
        raise _handle_unexpected_error()