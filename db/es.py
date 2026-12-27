import asyncio

from elasticsearch import AsyncElasticsearch

from config import settings
from logger import get_logger

logger = get_logger(__name__)

es_client: AsyncElasticsearch | None = None


async def connect_es() -> AsyncElasticsearch:
    """Create and verify the Elasticsearch client with bounded retries."""
    global es_client

    attempts = max(1, settings.ES_CONNECT_MAX_ATTEMPTS)
    delay = max(0.0, settings.ES_CONNECT_RETRY_DELAY_SECONDS)

    last_exc: Exception | None = None

    for attempt in range(1, attempts + 1):
        client = AsyncElasticsearch(
            hosts=[settings.ES_HOST],
            request_timeout=settings.ES_REQUEST_TIMEOUT,
            max_retries=settings.ES_MAX_RETRIES,
            retry_on_timeout=True,
        )

        try:
            info = await client.info()
            es_client = client
            logger.info(
                "Connected to Elasticsearch: %s (attempt %d/%d)",
                info["version"]["number"],
                attempt,
                attempts,
            )
            return es_client
        except Exception as exc:
            last_exc = exc
            await client.close()
            es_client = None
            logger.warning(
                "Elasticsearch connection attempt %d/%d failed: %s",
                attempt,
                attempts,
                exc,
            )
            if attempt < attempts and delay > 0:
                await asyncio.sleep(delay)

    logger.error("Failed to connect to Elasticsearch after %d attempts", attempts)
    raise ConnectionError("Unable to connect to Elasticsearch") from last_exc


async def close_es() -> None:
    global es_client

    if es_client is not None:
        await es_client.close()
        es_client = None
        logger.info("Elasticsearch connection closed")


def get_es() -> AsyncElasticsearch:
    if es_client is None:
        raise RuntimeError("Elasticsearch is not initialized")

    return es_client