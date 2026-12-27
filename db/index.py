from elasticsearch import AsyncElasticsearch
from elasticsearch.exceptions import (
    ApiError,
    ConnectionError as ESConnectionError,
    TransportError,
)

from config import settings
from db.index_config import (
    ANOMALY_INDEX_MAPPINGS,
    ERROR_PATTERN_INDEX_MAPPINGS,
    LOG_INDEX_MAPPINGS,
    IndexSpec,
    build_ilm_policy,
    build_index_template,
    build_initial_index_body,
    get_index_specs,
)
from logger import get_logger

logger = get_logger(__name__)

# Exported alias constants for backward compatibility across services/tests
LOG_INDEX_NAME = settings.ES_LOGS_ALIAS
ERROR_PATTERN_INDEX_NAME = settings.ES_ERROR_PATTERNS_ALIAS
ANOMALY_INDEX_NAME = settings.ES_ANOMALIES_ALIAS

# Exported mapping constants for backward compatibility
LOG_INDEX_MAPPING = {"mappings": LOG_INDEX_MAPPINGS}
ERROR_PATTERN_INDEX_MAPPING = {"mappings": ERROR_PATTERN_INDEX_MAPPINGS}
ANOMALY_INDEX_MAPPING = {"mappings": ANOMALY_INDEX_MAPPINGS}


async def ensure_ilm_policy(es: AsyncElasticsearch, spec: IndexSpec) -> None:
    """Create or update the ILM policy for an index specification."""
    if not settings.ES_ILM_ENABLED:
        logger.info("ILM is disabled; skipping policy '%s'", spec.ilm_policy_name)
        return

    body = build_ilm_policy(spec)
    await es.ilm.put_lifecycle(name=spec.ilm_policy_name, body=body)
    logger.info(
        "Elasticsearch ILM policy '%s' ensured (retention=%dd)",
        spec.ilm_policy_name,
        spec.retention_days,
    )


async def ensure_index_template(es: AsyncElasticsearch, spec: IndexSpec) -> None:
    """Create or update the composable index template for an index specification."""
    body = build_index_template(spec)
    await es.indices.put_index_template(name=spec.template_name, body=body)
    logger.info(
        "Elasticsearch index template '%s' ensured (pattern='%s')",
        spec.template_name,
        spec.index_pattern,
    )


async def ensure_index_with_alias(es: AsyncElasticsearch, spec: IndexSpec) -> str:
    """
    Ensure the alias and its backing index exist without recreating existing indices.

    Returns a short status string: 'alias_exists', 'legacy_index_exists',
    'alias_attached', or 'created'.
    """
    if await es.indices.exists_alias(name=spec.alias):
        logger.info("Elasticsearch alias '%s' already exists", spec.alias)
        return "alias_exists"

    # Protect existing non-aliased indices created before alias adoption
    if await es.indices.exists(index=spec.alias):
        logger.warning(
            "Concrete index '%s' already exists without alias; skipping creation. "
            "Reindex into '%s' to enable ILM rollover/retention.",
            spec.alias,
            spec.initial_index,
        )
        return "legacy_index_exists"

    if await es.indices.exists(index=spec.initial_index):
        await es.indices.put_alias(
            index=spec.initial_index,
            name=spec.alias,
            is_write_index=True,
        )
        logger.info(
            "Attached alias '%s' to existing index '%s'",
            spec.alias,
            spec.initial_index,
        )
        return "alias_attached"

    body = build_initial_index_body(spec)
    await es.indices.create(index=spec.initial_index, body=body)
    logger.info(
        "Created index '%s' with write alias '%s'",
        spec.initial_index,
        spec.alias,
    )
    return "created"


async def initialize_index(es: AsyncElasticsearch, spec: IndexSpec) -> str:
    """Ensure ILM policy, template, backing index, and alias for one IndexSpec."""
    await ensure_ilm_policy(es, spec)
    await ensure_index_template(es, spec)
    return await ensure_index_with_alias(es, spec)


async def initialize_indices(es: AsyncElasticsearch) -> dict[str, str]:
    """
    Initialize all managed Elasticsearch indices, templates, aliases, and ILM policies.

    Returns a mapping of spec name -> initialization status.
    """
    results: dict[str, str] = {}

    for spec in get_index_specs():
        try:
            results[spec.name] = await initialize_index(es, spec)
        except (ESConnectionError, TransportError, ApiError) as exc:
            logger.exception(
                "Elasticsearch initialization failed for '%s' (alias='%s')",
                spec.name,
                spec.alias,
            )
            results[spec.name] = f"error: {exc}"
            raise

    return results


# Backward-compatible helpers
async def create_log_index(es: AsyncElasticsearch) -> None:
    spec = next(s for s in get_index_specs() if s.name == "logs")
    await initialize_index(es, spec)


async def create_error_pattern_index(es: AsyncElasticsearch) -> None:
    spec = next(s for s in get_index_specs() if s.name == "error_patterns")
    await initialize_index(es, spec)


async def create_anomaly_index(es: AsyncElasticsearch) -> None:
    spec = next(s for s in get_index_specs() if s.name == "anomalies")
    await initialize_index(es, spec)