import math

from db.es import get_es
from db.index import LOG_INDEX_NAME
from logger import get_logger
from schemas.log_query_schema import LogQueryParams, LogQueryResponse, LogRecord

logger = get_logger(__name__)

# Elasticsearch default index.max_result_window is 10_000
MAX_RESULT_WINDOW = 10_000


def build_es_query(params: LogQueryParams) -> dict:
    """
    Build an Elasticsearch query body from validated LogQueryParams.
    """

    filters: list[dict] = []

    if params.level:
        filters.append({"term": {"level": params.level}})

    if params.service:
        filters.append({"term": {"service": params.service}})

    if params.environment:
        filters.append({"term": {"environment": params.environment}})

    if params.request_id:
        filters.append({"term": {"request_id": params.request_id}})

    if params.trace_id:
        filters.append({"term": {"trace_id": params.trace_id}})

    if params.start_time or params.end_time:
        time_range: dict[str, str] = {}
        if params.start_time:
            time_range["gte"] = params.start_time.isoformat()
        if params.end_time:
            time_range["lte"] = params.end_time.isoformat()
        filters.append({"range": {"timestamp": time_range}})

    query = {"bool": {"filter": filters}} if filters else {"match_all": {}}

    offset = (params.page - 1) * params.page_size

    return {
        "query": query,
        "from": offset,
        "size": params.page_size,
        "sort": [
            {"timestamp": {"order": params.sort}},
            {"event_id": {"order": params.sort}},
        ],
        "track_total_hits": True,
    }


async def query_logs(params: LogQueryParams) -> LogQueryResponse:
    """
    Search and retrieve paginated logs from Elasticsearch.
    """

    offset = (params.page - 1) * params.page_size
    if offset + params.page_size > MAX_RESULT_WINDOW:
        raise ValueError(
            f"Requested window exceeds Elasticsearch max_result_window ({MAX_RESULT_WINDOW})"
        )

    es = get_es()
    body = build_es_query(params)

    response = await es.search(
        index=LOG_INDEX_NAME,
        body=body,
    )

    hits_obj = response.get("hits", {})
    total_raw = hits_obj.get("total", 0)
    total = total_raw.get("value", 0) if isinstance(total_raw, dict) else int(total_raw)

    items = [
        LogRecord(**hit["_source"])
        for hit in hits_obj.get("hits", [])
        if "_source" in hit
    ]

    total_pages = math.ceil(total / params.page_size) if total > 0 else 0

    logger.info(
        "Log query completed",
        extra={
            "total": total,
            "returned": len(items),
            "page": params.page,
            "page_size": params.page_size,
            "sort": params.sort,
        },
    )

    return LogQueryResponse(
        items=items,
        total=total,
        page=params.page,
        page_size=params.page_size,
        total_pages=total_pages,
    )