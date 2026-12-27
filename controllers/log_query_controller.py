from datetime import datetime
from fastapi.encoders import jsonable_encoder
from elasticsearch.exceptions import ApiError, ConnectionError as ESConnectionError, TransportError
from fastapi import APIRouter, HTTPException, Query, status
from pydantic import ValidationError

from ingestion.schemas import LogLevel
from logger import get_logger
from schemas.log_query_schema import LogQueryParams, LogQueryResponse, SortOrder
from services.log_query_service import query_logs

logger = get_logger(__name__)

router = APIRouter(
    prefix="/api/v1",
    tags=["Logs"],
)


@router.get(
    "/logs",
    response_model=LogQueryResponse,
    status_code=status.HTTP_200_OK,
)
async def search_logs(
    level: LogLevel | None = Query(default=None, description="Filter by log level"),
    service: str | None = Query(default=None, min_length=1, max_length=128, description="Filter by service name"),
    environment: str | None = Query(default=None, min_length=1, max_length=64, description="Filter by environment"),
    request_id: str | None = Query(default=None, min_length=1, max_length=128, description="Filter by request ID"),
    trace_id: str | None = Query(default=None, min_length=1, max_length=128, description="Filter by trace ID"),
    start_time: datetime | None = Query(default=None, description="Inclusive start timestamp (ISO 8601 with timezone)"),
    end_time: datetime | None = Query(default=None, description="Inclusive end timestamp (ISO 8601 with timezone)"),
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=50, ge=1, le=200, description="Number of logs per page"),
    sort: SortOrder = Query(default="desc", description="Sort direction by timestamp: asc or desc"),
):
    try:
        params = LogQueryParams(
            level=level,
            service=service,
            environment=environment,
            request_id=request_id,
            trace_id=trace_id,
            start_time=start_time,
            end_time=end_time,
            page=page,
            page_size=page_size,
            sort=sort,
        )
    except ValidationError as exc:
        logger.warning(
            "Invalid log query parameters",
            extra={"error_count": len(exc.errors())},
        )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=jsonable_encoder(exc.errors()),
        )

    try:
        return await query_logs(params)

    except ValueError as exc:
        logger.warning("Log query rejected", extra={"reason": str(exc)})
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )

    except (ESConnectionError, ApiError, TransportError):
        logger.exception("Elasticsearch log query failed")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Log query service is temporarily unavailable",
        )

    except Exception:
        logger.exception("Unexpected error during log query")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during log query",
        )