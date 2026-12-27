from dataclasses import dataclass
from typing import Any

from config import settings


@dataclass(frozen=True)
class IndexSpec:
    name: str
    alias: str
    initial_index: str
    index_pattern: str
    template_name: str
    ilm_policy_name: str
    mappings: dict[str, Any]
    use_rollover: bool = False
    rollover_max_age: str | None = None
    rollover_max_size: str | None = None
    retention_days: int = 30


def _base_settings(
    *,
    ilm_policy_name: str,
    rollover_alias: str | None = None,
) -> dict[str, Any]:
    index_settings: dict[str, Any] = {
        "number_of_shards": settings.ES_NUMBER_OF_SHARDS,
        "number_of_replicas": settings.ES_NUMBER_OF_REPLICAS,
        "refresh_interval": settings.ES_REFRESH_INTERVAL,
        "codec": "best_compression",
    }

    if settings.ES_ILM_ENABLED:
        lifecycle: dict[str, Any] = {"name": ilm_policy_name}
        if rollover_alias:
            lifecycle["rollover_alias"] = rollover_alias
        index_settings["lifecycle"] = lifecycle

    return index_settings


LOG_INDEX_MAPPINGS: dict[str, Any] = {
    "dynamic": "strict",
    "properties": {
        "timestamp": {"type": "date"},
        "level": {"type": "keyword"},
        "message": {
            "type": "text",
            "fields": {
                "keyword": {
                    "type": "keyword",
                    "ignore_above": 1024,
                }
            },
        },
        "service": {"type": "keyword"},
        "environment": {"type": "keyword"},
        "source": {"type": "keyword"},
        "request_id": {"type": "keyword"},
        "trace_id": {"type": "keyword"},
        "span_id": {"type": "keyword"},
        "host": {"type": "keyword"},
        "attributes": {"type": "flattened"},
        "event_id": {"type": "keyword"},
    },
}

ERROR_PATTERN_INDEX_MAPPINGS: dict[str, Any] = {
    "dynamic": "strict",
    "properties": {
        "fingerprint": {"type": "keyword"},
        "normalized_message": {
            "type": "text",
            "fields": {
                "keyword": {
                    "type": "keyword",
                    "ignore_above": 1024,
                }
            },
        },
        "occurrence_count": {"type": "long"},
        "first_seen": {"type": "date"},
        "last_seen": {"type": "date"},
        "affected_services": {"type": "keyword"},
        "severity_distribution": {
            "type": "object",
            "dynamic": "strict",
            "properties": {
                "ERROR": {"type": "long"},
                "CRITICAL": {"type": "long"},
            },
        },
        "recent_samples": {"type": "text"},
    },
}

ANOMALY_INDEX_MAPPINGS: dict[str, Any] = {
    "dynamic": "strict",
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
    },
}


def get_index_specs() -> list[IndexSpec]:
    """Return all managed LogMind index specifications from current settings."""
    logs_alias = settings.ES_LOGS_ALIAS
    patterns_alias = settings.ES_ERROR_PATTERNS_ALIAS
    anomalies_alias = settings.ES_ANOMALIES_ALIAS

    return [
        IndexSpec(
            name="logs",
            alias=logs_alias,
            initial_index=f"{logs_alias}-000001",
            index_pattern=f"{logs_alias}-*",
            template_name=f"{logs_alias}-template",
            ilm_policy_name=f"{logs_alias}-policy",
            mappings=LOG_INDEX_MAPPINGS,
            use_rollover=True,
            rollover_max_age=settings.ES_LOGS_ROLLOVER_MAX_AGE,
            rollover_max_size=settings.ES_LOGS_ROLLOVER_MAX_SIZE,
            retention_days=settings.ES_LOGS_RETENTION_DAYS,
        ),
        IndexSpec(
            name="error_patterns",
            alias=patterns_alias,
            initial_index=f"{patterns_alias}-000001",
            index_pattern=f"{patterns_alias}-*",
            template_name=f"{patterns_alias}-template",
            ilm_policy_name=f"{patterns_alias}-policy",
            mappings=ERROR_PATTERN_INDEX_MAPPINGS,
            use_rollover=False,
            retention_days=settings.ES_ERROR_PATTERNS_RETENTION_DAYS,
        ),
        IndexSpec(
            name="anomalies",
            alias=anomalies_alias,
            initial_index=f"{anomalies_alias}-000001",
            index_pattern=f"{anomalies_alias}-*",
            template_name=f"{anomalies_alias}-template",
            ilm_policy_name=f"{anomalies_alias}-policy",
            mappings=ANOMALY_INDEX_MAPPINGS,
            use_rollover=False,
            retention_days=settings.ES_ANOMALIES_RETENTION_DAYS,
        ),
    ]


def build_ilm_policy(spec: IndexSpec) -> dict[str, Any]:
    """Build an Elasticsearch ILM policy body for an IndexSpec."""
    hot_actions: dict[str, Any] = {}
    if spec.use_rollover:
        rollover: dict[str, str] = {}
        if spec.rollover_max_age:
            rollover["max_age"] = spec.rollover_max_age
        if spec.rollover_max_size:
            rollover["max_primary_shard_size"] = spec.rollover_max_size
        if rollover:
            hot_actions["rollover"] = rollover

    return {
        "policy": {
            "phases": {
                "hot": {
                    "min_age": "0ms",
                    "actions": hot_actions,
                },
                "delete": {
                    "min_age": f"{spec.retention_days}d",
                    "actions": {
                        "delete": {},
                    },
                },
            }
        }
    }


def build_index_template(spec: IndexSpec) -> dict[str, Any]:
    """Build a composable Elasticsearch index template for an IndexSpec."""
    return {
        "index_patterns": [spec.index_pattern],
        "template": {
            "settings": _base_settings(
                ilm_policy_name=spec.ilm_policy_name,
                rollover_alias=spec.alias if spec.use_rollover else None,
            ),
            "mappings": spec.mappings,
        },
        "priority": 100,
    }


def build_initial_index_body(spec: IndexSpec) -> dict[str, Any]:
    """Build the creation body for an initial alias-backed index."""
    return {
        "settings": _base_settings(
            ilm_policy_name=spec.ilm_policy_name,
            rollover_alias=spec.alias if spec.use_rollover else None,
        ),
        "mappings": spec.mappings,
        "aliases": {
            spec.alias: {
                "is_write_index": True,
            }
        },
    }