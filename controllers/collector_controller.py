from fastapi import APIRouter, HTTPException, Request, status

from schemas.collector_schema import CollectorHealthResponse
from services.collector_health_service import get_collector_health

from logger import get_logger

logger = get_logger(__name__)

router = APIRouter(
    prefix="/api/v1/collector",
    tags=["Collector"]
)


@router.get(
    "/health",
    response_model=CollectorHealthResponse
)
async def collector_health(request: Request):

    try:
        storage = request.app.state.collector_storage
        result = get_collector_health(storage)
        logger.info(
            "Collector health request completed",
            extra={"collector_status": result["status"]},
        )
        return result

    except Exception:
        logger.exception("Failed to retrieve collector health")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal server error while retrieving collector health",
        )