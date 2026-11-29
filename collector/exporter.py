
import asyncio
import logging
from typing import Any

import httpx

from collector.config import settings

logger = logging.getLogger(__name__)


class LogExporter:

    def __init__(self):
        self.client = httpx.AsyncClient(
            timeout=settings.REQUEST_TIMEOUT
        )

    async def send_batch(
        self,
        events: list[dict[str, Any]]
    ) -> set[str] | None:

        if not events:
            return set()

        payload = {"events": events}
        expected_ids = {
            str(event["event_id"])
            for event in events
        }

        for attempt in range(settings.MAX_RETRIES + 1):

            try:
                response = await self.client.post(
                    settings.INGESTION_URL,
                    json=payload
                )

                response.raise_for_status()

                result = response.json()

                failed_count = result.get("failed", 0)
                accepted_count = result.get("accepted", 0)
                failed_ids = result.get("failed_ids", [])

                if not isinstance(failed_ids, list):
                    raise ValueError("Invalid failed_ids response")

                failed_ids = set(failed_ids)

                if (
                    accepted_count + failed_count != len(events)
                    or len(failed_ids) != failed_count
                    or not failed_ids.issubset(expected_ids)
                ):
                    raise ValueError(
                        "Backend returned inconsistent batch results"
                    )

                if failed_ids:
                    logger.error(
                        "Backend rejected %s events",
                        len(failed_ids)
                    )

                return failed_ids

            except (httpx.HTTPError, ValueError) as exc:

                logger.warning(
                    "Batch delivery failed (attempt %s): %s",
                    attempt + 1,
                    exc
                )

                if attempt < settings.MAX_RETRIES:
                    delay = settings.RETRY_BACKOFF * (2 ** attempt)
                    await asyncio.sleep(delay)

        logger.error("Batch delivery failed after all retries")
        return None

    async def close(self):
        await self.client.aclose()
