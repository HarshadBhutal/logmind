import hashlib
import math
import re
from datetime import timezone

from elasticsearch.exceptions import (
    ApiError,
    ConnectionError as ESConnectionError,
    NotFoundError,
    TransportError,
)

from db.es import get_es
from db.index import ERROR_PATTERN_INDEX_NAME
from ingestion.schemas import LogEvent
from logger import get_logger
from schemas.error_pattern_schema import (
    ErrorPatternQueryParams,
    ErrorPatternQueryResponse,
    ErrorPatternRecord,
)

logger = get_logger(__name__)

ANALYZED_LEVELS = frozenset({"ERROR", "CRITICAL"})
MAX_RECENT_SAMPLES = 5
MAX_RESULT_WINDOW = 10_000

# Ordered so specific dynamic tokens are replaced before generic numbers.
_NORMALIZATION_RULES: list[tuple[re.Pattern[str], str]] = [
    # UUIDs
    (
        re.compile(
            r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"
        ),
        "<UUID>",
    ),
    # ISO 8601 timestamps
    (
        re.compile(
            r"\b\d{4}-\d{2}-\d{2}[t ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:z|[+-]\d{2}:?\d{2})?\b"
        ),
        "<TIMESTAMP>",
    ),
    # Standalone dates (YYYY-MM-DD)
    (re.compile(r"\b\d{4}-\d{2}-\d{2}\b"), "<DATE>"),
    # IPv4 addresses
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<IP>"),
    # IPv6 addresses
    (re.compile(r"\b(?:[0-9a-f]{1,4}:){2,7}[0-9a-f]{1,4}\b"), "<IP>"),
    # Windows file paths
    (
        re.compile(r'[a-z]:\\(?:[^\\/:*?"<>|\s]+\\)*[^\\/:*?"<>|\s]*'),
        "<PATH>",
    ),
    # Unix file paths
    (
        re.compile(r"(?<![a-z0-9_])/(?:[a-z0-9._-]+/)+[a-z0-9._-]+"),
        "<PATH>",
    ),
    # Hex values (0x... or 16+ hex chars)
    (re.compile(r"\b0x[0-9a-f]+\b|\b[0-9a-f]{16,}\b"), "<HEX>"),
    # Standalone numeric values (integers and floats)
    (re.compile(r"\b\d+(?:\.\d+)?\b"), "<NUM>"),
]

_WHITESPACE_RE = re.compile(r"\s+")

_UPSERT_PATTERN_SCRIPT = """
ctx._source.occurrence_count += 1;

Instant incoming = Instant.parse(params.timestamp);
Instant firstSeen = Instant.parse(ctx._source.first_seen);
Instant lastSeen = Instant.parse(ctx._source.last_seen);

if (incoming.isBefore(firstSeen)) {
    ctx._source.first_seen = params.timestamp;
}
if (incoming.isAfter(lastSeen)) {
    ctx._source.last_seen = params.timestamp;
}

if (!ctx._source.affected_services.contains(params.service)) {
    ctx._source.affected_services.add(params.service);
}

def levelCount = ctx._source.severity_distribution.getOrDefault(params.level, 0L);
ctx._source.severity_distribution.put(params.level, levelCount + 1L);

if (!ctx._source.recent_samples.contains(params.sample)) {
    ctx._source.recent_samples.add(params.sample);
    while (ctx._source.recent_samples.size() > params.max_samples) {
        ctx._source.recent_samples.remove(0);
    }
}
"""


def normalize_message(message: str) -> str:
    """
    Normalize dynamic values, casing, and whitespace in an error message.
    """
    normalized = message.lower()

    for pattern, placeholder in _NORMALIZATION_RULES:
        normalized = pattern.sub(placeholder, normalized)

    normalized = _WHITESPACE_RE.sub(" ", normalized).strip()
    return normalized


def generate_fingerprint(normalized_message: str) -> str:
    """
    Generate a deterministic SHA-256 fingerprint for a normalized error message.
    """
    return hashlib.sha256(normalized_message.encode("utf-8")).hexdigest()


async def record_error_patterns(events: list[LogEvent]) -> None:
    """
    Analyze ingested log events and upsert detected error patterns in Elasticsearch.

    Failures are logged and suppressed so pattern detection never disrupts log ingestion.
    """
    error_events = [event for event in events if event.level in ANALYZED_LEVELS]
    if not error_events:
        return

    try:
        es = get_es()
    except Exception:
        logger.exception("Elasticsearch client unavailable for error pattern detection")
        return

    for event in error_events:
        normalized = normalize_message(event.message)
        fingerprint = generate_fingerprint(normalized)
        timestamp_iso = event.timestamp.astimezone(timezone.utc).isoformat()

        upsert_doc = {
            "fingerprint": fingerprint,
            "normalized_message": normalized,
            "occurrence_count": 1,
            "first_seen": timestamp_iso,
            "last_seen": timestamp_iso,
            "affected_services": [event.service],
            "severity_distribution": {event.level: 1},
            "recent_samples": [event.message],
        }

        try:
            await es.update(
                index=ERROR_PATTERN_INDEX_NAME,
                id=fingerprint,
                script={
                    "source": _UPSERT_PATTERN_SCRIPT,
                    "lang": "painless",
                    "params": {
                        "timestamp": timestamp_iso,
                        "service": event.service,
                        "level": event.level,
                        "sample": event.message,
                        "max_samples": MAX_RECENT_SAMPLES,
                    },
                },
                upsert=upsert_doc,
                retry_on_conflict=3,
            )
        except (ESConnectionError, ApiError, TransportError):
            logger.exception(
                "Failed to upsert error pattern",
                extra={"fingerprint": fingerprint},
            )
        except Exception:
            logger.exception(
                "Unexpected error while recording error pattern",
                extra={"fingerprint": fingerprint},
            )


def build_error_pattern_query(params: ErrorPatternQueryParams) -> dict:
    """
    Build an Elasticsearch query body from validated ErrorPatternQueryParams.
    """
    filters: list[dict] = []

    if params.service:
        filters.append({"term": {"affected_services": params.service}})

    if params.severity:
        filters.append(
            {"range": {f"severity_distribution.{params.severity}": {"gt": 0}}}
        )

    if params.start_time or params.end_time:
        time_range: dict[str, str] = {}
        if params.start_time:
            time_range["gte"] = params.start_time.isoformat()
        if params.end_time:
            time_range["lte"] = params.end_time.isoformat()
        filters.append({"range": {"last_seen": time_range}})

    query = {"bool": {"filter": filters}} if filters else {"match_all": {}}
    offset = (params.page - 1) * params.page_size

    return {
        "query": query,
        "from": offset,
        "size": params.page_size,
        "sort": [
            {params.sort_by: {"order": params.sort_order}},
            {"fingerprint": {"order": "asc"}},
        ],
        "track_total_hits": True,
    }


async def query_error_patterns(
    params: ErrorPatternQueryParams,
) -> ErrorPatternQueryResponse:
    """
    Search and retrieve paginated error patterns from Elasticsearch.
    """
    offset = (params.page - 1) * params.page_size
    if offset + params.page_size > MAX_RESULT_WINDOW:
        raise ValueError(
            f"Requested window exceeds Elasticsearch max_result_window ({MAX_RESULT_WINDOW})"
        )

    es = get_es()
    body = build_error_pattern_query(params)

    response = await es.search(
        index=ERROR_PATTERN_INDEX_NAME,
        body=body,
    )

    hits_obj = response.get("hits", {})
    total_raw = hits_obj.get("total", 0)
    total = total_raw.get("value", 0) if isinstance(total_raw, dict) else int(total_raw)

    items = [
        ErrorPatternRecord(**hit["_source"])
        for hit in hits_obj.get("hits", [])
        if "_source" in hit
    ]

    total_pages = math.ceil(total / params.page_size) if total > 0 else 0

    logger.info(
        "Error pattern query completed",
        extra={
            "total": total,
            "returned": len(items),
            "page": params.page,
            "page_size": params.page_size,
            "sort_by": params.sort_by,
            "sort_order": params.sort_order,
        },
    )

    return ErrorPatternQueryResponse(
        items=items,
        total=total,
        page=params.page,
        page_size=params.page_size,
        total_pages=total_pages,
    )


async def get_error_pattern_by_fingerprint(
    fingerprint: str,
) -> ErrorPatternRecord | None:
    """
    Retrieve a single error pattern by its fingerprint, or None if not found.
    """
    es = get_es()

    try:
        response = await es.get(
            index=ERROR_PATTERN_INDEX_NAME,
            id=fingerprint,
        )
    except NotFoundError:
        logger.info(
            "Error pattern not found",
            extra={"fingerprint": fingerprint},
        )
        return None

    source = response.get("_source")
    if not source:
        return None

    return ErrorPatternRecord(**source)