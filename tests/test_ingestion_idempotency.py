import pytest
from uuid import uuid4

from db.es import connect_es, close_es, get_es
from db.index import LOG_INDEX_NAME, create_log_index
from ingestion.schemas import BatchLogRequest, LogEvent
from services.ingestion_service import ingest_logs


@pytest.mark.anyio
async def test_duplicate_event_does_not_create_duplicate_documents():
    await connect_es()
    es = get_es()

    await create_log_index(es)

    event_id = uuid4()

    try:
        # First submission.
        event1 = LogEvent(
            event_id=event_id,
            level="ERROR",
            message="Database connection failed",
            service="logmind-test"
        )

        batch1 = BatchLogRequest(events=[event1])

        result1 = await ingest_logs(batch1)

        assert result1["accepted"] == 1
        assert result1["failed"] == 0

        # Second submission with the same ID.
        event2 = LogEvent(
            event_id=event_id,
            level="ERROR",
            message="Database connection recovered",
            service="logmind-test"
        )

        batch2 = BatchLogRequest(events=[event2])

        result2 = await ingest_logs(batch2)

        assert result2["accepted"] == 1
        assert result2["failed"] == 0

        # Verify the document exists and was updated.
        document = await es.get(
            index=LOG_INDEX_NAME,
            id=str(event_id)
        )

        assert document["_source"]["message"] == "Database connection recovered"

        # Verify the existing document was updated.
        document = await es.get(
            index=LOG_INDEX_NAME,
            id=str(event_id)
        )

        assert (
            document["_source"]["message"]
            == "Database connection recovered"
        )

    finally:
        try:
            await es.options(ignore_status=404).delete(
                index=LOG_INDEX_NAME,
                id=str(event_id)
            )
        finally:
            await close_es()