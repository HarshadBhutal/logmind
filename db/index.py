
from elasticsearch import AsyncElasticsearch

from logger import get_logger

logger = get_logger(__name__)

LOG_INDEX_NAME = "logmind-logs"


LOG_INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "timestamp": {
                "type": "date"
            },
            "level": {
                "type": "keyword"
            },
            "message": {
                "type": "text",
                "fields": {
                    "keyword": {
                        "type": "keyword",
                        "ignore_above": 1024
                    }
                }
            },
            "service": {
                "type": "keyword"
            },
            "environment": {
                "type": "keyword"
            },
            "source": {
                "type": "keyword"
            },
            "request_id": {
                "type": "keyword"
            },
            "trace_id": {
                "type": "keyword"
            },
            "span_id": {
                "type": "keyword"
            },
            "host": {
                "type": "keyword"
            },
            "attributes": {
                "type": "flattened"
            },
            "event_id": {
                "type": "keyword"
            },
        }
    }
}


async def create_log_index(es: AsyncElasticsearch) -> None:
    """
    Create the LogMind index if it does not already exist.
    """

    exists = await es.indices.exists(index=LOG_INDEX_NAME)

    if exists:
        logger.info(
            "Elasticsearch index '%s' already exists",
            LOG_INDEX_NAME
        )
        return

    await es.indices.create(
        index=LOG_INDEX_NAME,
        body=LOG_INDEX_MAPPING
    )

    logger.info(
        "Elasticsearch index '%s' created successfully",
        LOG_INDEX_NAME
    )


ERROR_PATTERN_INDEX_NAME = "logmind-error-patterns"


ERROR_PATTERN_INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "fingerprint": {
                "type": "keyword"
            },
            "normalized_message": {
                "type": "text",
                "fields": {
                    "keyword": {
                        "type": "keyword",
                        "ignore_above": 1024
                    }
                }
            },
            "occurrence_count": {
                "type": "long"
            },
            "first_seen": {
                "type": "date"
            },
            "last_seen": {
                "type": "date"
            },
            "affected_services": {
                "type": "keyword"
            },
            "severity_distribution": {
                "type": "object",
                "dynamic": True,
                "properties": {
                    "ERROR": {"type": "long"},
                    "CRITICAL": {"type": "long"}
                }
            },
            "recent_samples": {
                "type": "text"
            }
        }
    }
}


async def create_error_pattern_index(es: AsyncElasticsearch) -> None:
    """
    Create the LogMind error patterns index if it does not already exist.
    """

    exists = await es.indices.exists(index=ERROR_PATTERN_INDEX_NAME)

    if exists:
        logger.info(
            "Elasticsearch index '%s' already exists",
            ERROR_PATTERN_INDEX_NAME
        )
        return

    await es.indices.create(
        index=ERROR_PATTERN_INDEX_NAME,
        body=ERROR_PATTERN_INDEX_MAPPING
    )

    logger.info(
        "Elasticsearch index '%s' created successfully",
        ERROR_PATTERN_INDEX_NAME
    )

ANOMALY_INDEX_NAME = "logmind-anomalies"


ANOMALY_INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "anomaly_id": {"type": "keyword"},
            "anomaly_type": {"type": "keyword"},
            "severity": {"type": "keyword"},
            "severity_rank": {"type": "integer"},
            "status": {"type": "keyword"},
            "service": {"type": "keyword"},
            "environment": {"type": "keyword"},
            "affected_services": {"type": "keyword"},
            "first_detected": {"type": "date"},
            "last_detected": {"type": "date"},
            "occurrence_count": {"type": "long"},
            "window_start": {"type": "date"},
            "window_end": {"type": "date"},
            "window_minutes": {"type": "integer"},
            "metrics": {"type": "flattened"},
            "description": {"type": "text"},
        }
    }
}


async def create_anomaly_index(es: AsyncElasticsearch) -> None:
    """
    Create the LogMind anomalies index if it does not already exist.
    """
    exists = await es.indices.exists(index=ANOMALY_INDEX_NAME)

    if exists:
        logger.info(
            "Elasticsearch index '%s' already exists",
            ANOMALY_INDEX_NAME,
        )
        return

    await es.indices.create(
        index=ANOMALY_INDEX_NAME,
        body=ANOMALY_INDEX_MAPPING,
    )

    logger.info(
        "Elasticsearch index '%s' created successfully",
        ANOMALY_INDEX_NAME,
    )