from services.error_pattern_service import record_error_patterns
from elasticsearch.helpers import async_bulk

from db.es import get_es
from db.index import LOG_INDEX_NAME
from ingestion.schemas import BatchLogRequest
from logger import get_logger

logger = get_logger(__name__)


async def ingest_logs(batch: BatchLogRequest) -> dict:
    """
    Insert a batch of log events into Elasticsearch.
    """

    es = get_es()

    actions = [
        {
            "_index": LOG_INDEX_NAME,
            "_id": str(event.event_id),
            "_source": event.model_dump(
                mode="json",
                exclude_none=True
            )
        }
        for event in batch.events
    ]

    success_count, errors = await async_bulk(
        es,
        actions,
        raise_on_error=False,
        raise_on_exception=True
    )

    failed_count = len(errors)
    failed_ids = [
        details.get("_id")
        for item in errors
        for details in item.values()
        if details.get("_id") is not None
    ]

    failed_id_set = set(failed_ids)
    ingested_events = [
        event for event in batch.events if str(event.event_id) not in failed_id_set
    ]
    if ingested_events:
        await record_error_patterns(ingested_events)
        
    # Keep the response manageable if many documents fail.
    error_details = []

    for item in errors[:20]:
        operation, details = next(iter(item.items()))

        error = details.get("error", {})

        error_details.append({
            "operation": operation,
            "id": details.get("_id"),
            "type": error.get("type") if isinstance(error, dict) else None,
            "reason": error.get("reason") if isinstance(error, dict) else str(error)
        })

    logger.info(
        "Log ingestion completed",
        extra={
            "batch_size": len(batch.events),
            "accepted": success_count,
            "failed": failed_count,
        },
    )

    if failed_count:
        logger.warning(
            "Some log events failed during Elasticsearch insertion",
            extra={"failed": failed_count},
        )

    return {
        "accepted": success_count,
        "failed": failed_count,
        "failed_ids": failed_ids,
        "errors": error_details
    }
