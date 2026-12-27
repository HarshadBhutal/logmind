from datetime import datetime

from elasticsearch.exceptions import (
    ApiError,
    ConnectionError as ESConnectionError,
    TransportError,
)
from fastapi import APIRouter, Body, HTTPException, Query, status
from fastapi.encoders import jsonable_encoder
from pydantic import ValidationError

from logger import get_logger
from schemas.anomaly_schema import (
    AnomalyDetectionRequest,
    AnomalyDetectionResponse,
    AnomalyQueryParams,
    AnomalyQueryResponse,
    AnomalyRecord,
    AnomalySeverity,
    AnomalySortBy,
    AnomalyStatus,
    AnomalyType,
    SortOrder,
)
from services.anomaly_detection_service import (
    get_anomaly_by_id,
    query_anomalies,
    run_anomaly_detection,
)

logger = get_logger(__name__)

router = APIRouter(
    prefix="/api/v1",
    tags=["Anomalies"],
)


@router.get(
    "/anomalies",
    response_model=AnomalyQueryResponse,
    status_code=status.HTTP_200_OK,
)
async def list_anomalies(
    service: str | None = Query(
        default=None, min_length=1, max_length=128, description="Filter by service name"
    ),
    environment: str | None = Query(
        default=None, min_length=1, max_length=64, description="Filter by environment"
    ),
    severity: AnomalySeverity | None = Query(
        default=None, description="Filter by anomaly severity"
    ),
    anomaly_type: AnomalyType | None = Query(
        default=None, description="Filter by anomaly type"
    ),
    status_filter: AnomalyStatus | None = Query(
        default=None, alias="status", description="Filter by anomaly status"
    ),
    start_time: datetime | None = Query(
        default=None,
        description="Inclusive start timestamp for last_detected (ISO 8601 with timezone)",
    ),
    end_time: datetime | None = Query(
        default=None,
        description="Inclusive end timestamp for last_detected (ISO 8601 with timezone)",
    ),
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=50, ge=1, le=200, description="Number of anomalies per page"),
    sort_by: AnomalySortBy = Query(
        default="last_detected",
        description="Sort field: last_detected, first_detected, severity_rank, or occurrence_count",
    ),
    sort_order: SortOrder = Query(
        default="desc", description="Sort direction: asc or desc"
    ),
):
    try:
        params = AnomalyQueryParams(
            service=service,
            environment=environment,
            severity=severity,
            anomaly_type=anomaly_type,
            status=status_filter,
            start_time=start_time,
            end_time=end_time,
            page=page,
            page_size=page_size,
            sort_by=sort_by,
            sort_order=sort_order,
        )
    except ValidationError as exc:
        logger.warning(
            "Invalid anomaly query parameters",
            extra={"error_count": len(exc.errors())},
        )
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=jsonable_encoder(exc.errors()),
        )

    try:
        return await query_anomalies(params)
    except ValueError as exc:
        logger.warning("Anomaly query rejected", extra={"reason": str(exc)})
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )
    except (ESConnectionError, ApiError, TransportError):
        logger.exception("Elasticsearch anomaly query failed")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Anomaly service is temporarily unavailable",
        )
    except Exception:
        logger.exception("Unexpected error during anomaly query")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during anomaly query",
        )


@router.get(
    "/anomalies/{anomaly_id}",
    response_model=AnomalyRecord,
    status_code=status.HTTP_200_OK,
)
async def get_anomaly(anomaly_id: str):
    try:
        anomaly = await get_anomaly_by_id(anomaly_id)
    except (ESConnectionError, ApiError, TransportError):
        logger.exception("Elasticsearch anomaly lookup failed")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Anomaly service is temporarily unavailable",
        )
    except Exception:
        logger.exception("Unexpected error during anomaly lookup")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during anomaly lookup",
        )

    if anomaly is None:
        logger.info(
            "Anomaly lookup returned no match",
            extra={"anomaly_id": anomaly_id},
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Anomaly not found",
        )

    return anomaly


@router.post(
    "/anomalies/detect",
    response_model=AnomalyDetectionResponse,
    status_code=status.HTTP_200_OK,
)
async def trigger_anomaly_detection(
    payload: AnomalyDetectionRequest | None = Body(default=None),
):
    logger.info("Anomaly detection triggered")
    try:
        return await run_anomaly_detection(payload)
    except Exception:
        logger.exception("Unexpected error during anomaly detection trigger")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error during anomaly detection",
        )