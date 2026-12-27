from datetime import datetime

from elasticsearch.exceptions import (
    ApiError,
    ConnectionError as ESConnectionError,
    TransportError,
)
from fastapi import APIRouter, HTTPException, Query, status
from fastapi.encoders import jsonable_encoder
from pydantic import ValidationError

from ingestion.schemas import LogLevel
from logger import get_logger
from schemas.error_pattern_schema import (
    ErrorPatternQueryParams,
    ErrorPatternQueryResponse,
    ErrorPatternRecord,
    ErrorPatternSortBy,
    SortOrder,
)
from services.error_pattern_service import (
    get_error_pattern_by_fingerprint,
    query_error_patterns,
)

logger = get_logger(__name__)

router = APIRouter(
    prefix="/api/v1",
    tags=["Error Patterns"],
)


@router.get(
    "/error-patterns",
    response_model=ErrorPatternQueryResponse,
    status_code=status.HTTP_200_OK,
)
async def list_error_patterns(
    service: str | None = Query(
        default=None, min_length=1, max_length=128, description="Filter by affected service"
    ),
    severity: LogLevel | None = Query(
        default=None, description="Filter by severity present in pattern"
    ),
    start_time: datetime | None = Query(
        default=None, description="Inclusive start timestamp for last_seen (ISO 8601 with timezone)"
    ),
    end_time: datetime | None = Query(
        default=None, description="Inclusive end timestamp for last_seen (ISO 8601 with timezone)"
    ),
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=50, ge=1, le=200, description="Number of patterns per page"),
    sort_by: ErrorPatternSortBy = Query(
        default="occurrence_count", description="Sort field: occurrence_count or last_seen"
    ),
    sort_order: SortOrder = Query(
        default="desc", description="Sort direction: asc or desc"
    ),
):
    try:
        params = ErrorPatternQueryParams(
            service=service,
            severity=severity,
            start_time=start_time,
            end_time=end_time,
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_order=sort_order,
        )
    except ValidationError as exc:
        logger.warning(
            "Invalid error pattern query parameters",
            extra={"error_count": len(exc.errors())},
        )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=jsonable_encoder(exc.errors()),
        )

    try:
        return await query_error_patterns(params)

    except ValueError as exc:
        logger.warning("Error pattern query rejected", extra={"reason": str(exc)})
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )

    except (ESConnectionError, ApiError, TransportError):
        logger.exception("Elasticsearch error pattern query failed")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Error pattern service is temporarily unavailable",
        )

    except Exception:
        logger.exception("Unexpected error during error pattern query")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during error pattern query",
        )


@router.get(
    "/error-patterns/{fingerprint}",
    response_model=ErrorPatternRecord,
    status_code=status.HTTP_200_OK,
)
async def get_error_pattern(fingerprint: str):
    try:
        pattern = await get_error_pattern_by_fingerprint(fingerprint)
    except (ESConnectionError, ApiError, TransportError):
        logger.exception("Elasticsearch error pattern lookup failed")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Error pattern service is temporarily unavailable",
        )
    except Exception:
        logger.exception("Unexpected error during error pattern lookup")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during error pattern lookup",
        )

    if pattern is None:
        logger.info(
            "Error pattern lookup returned no match",
            extra={"fingerprint": fingerprint},
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Error pattern not found",
        )

    return pattern