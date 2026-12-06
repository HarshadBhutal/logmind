
import asyncio
import logging

from collector.buffer import LogBuffer
from collector.config import settings
from collector.exporter import LogExporter
from collector.parser import LogParser
from collector.reader import FileReader
from collector.storage import SQLiteLogStorage
from collector.metrics import CollectorMetrics

logger = logging.getLogger(__name__)


class LogCollector:
    def __init__(
        self,
        buffer_storage: SQLiteLogStorage | None = None
    ):
        self.reader = FileReader()
        self.parser = LogParser()
        storage = buffer_storage or SQLiteLogStorage(settings.BUFFER_DB_PATH)
        self.buffer = LogBuffer(
            capacity=settings.BUFFER_CAPACITY,
            storage=storage
        )
        self.exporter = LogExporter()
        self.metrics = CollectorMetrics()
        self.running = False
        self.shutdown_event = asyncio.Event()

    async def collect_logs(self):
        """Read, parse, and buffer incoming log lines."""
        try:
            async for raw_line in self.reader.read_lines():
                if not self.running:
                    break

                event = self.parser.parse(raw_line)

                if event is None:
                    logger.warning("Skipping invalid log line: %s", raw_line)
                    continue

                if self.buffer.add(event):
                    self.metrics.record_collected()
                else:
                    self.metrics.record_dropped()

                    logger.warning(
                        "Log buffer is full. Dropped events: %s",
                        self.buffer.dropped
                    )
        except asyncio.CancelledError:
            logger.info("Log collection task cancelled")
            raise

    async def export_logs(self):
        """Export buffered events while collection is active."""
        while self.running:
            batch = self.buffer.peek_batch(settings.BATCH_SIZE)

            if not batch:
                await asyncio.sleep(settings.POLL_INTERVAL)
                continue

            failed_ids = await self.exporter.send_batch(batch)
            if failed_ids is None:
                self.metrics.record_failed(len(batch))

                logger.warning(
                    "Batch delivery failed. Events remain in buffer."
                )
                await asyncio.sleep(settings.RETRY_BACKOFF)
                continue

            successful_ids = {
                str(event["event_id"])
                for event in batch
            } - failed_ids

            self.metrics.record_failed(len(failed_ids))

            acknowledged = self.buffer.acknowledge_ids(successful_ids)

            self.metrics.record_exported(acknowledged)

            logger.info(
                "Exported %s events; %s events remain in buffer",
                acknowledged,
                self.buffer.size
            )

            if failed_ids:
                await asyncio.sleep(settings.RETRY_BACKOFF)

    async def flush_buffer(self):
        """Attempt to export remaining events during shutdown."""
        logger.info("Flushing remaining buffered events")

        try:
            while self.buffer.size > 0:
                batch = self.buffer.peek_batch(settings.BATCH_SIZE)

                failed_ids = await self.exporter.send_batch(batch)

                if failed_ids is None:
                    self.metrics.record_failed(len(batch))

                    logger.error(
                        "Unable to export remaining buffered events"
                    )
                    break

                successful_ids = {
                    str(event["event_id"])
                    for event in batch
                } - failed_ids

                self.metrics.record_failed(len(failed_ids))

                acknowledged = self.buffer.acknowledge_ids(successful_ids)

                self.metrics.record_exported(acknowledged)

                logger.info("Flushed %s events", acknowledged)

                if failed_ids:
                    logger.error(
                        "%s events could not be delivered during shutdown",
                        len(failed_ids)
                    )
                    break

        except Exception:
            logger.exception("Error while flushing buffer")

        if self.buffer.size:
            logger.warning(
                "%s events remain in persistent storage "
                "and will be retried on the next startup",
                self.buffer.size
            )
            
    async def start(self):
        """Start collection and export tasks."""
        self.running = True
        pending_events = self.buffer.size

        if pending_events:
            logger.info(
                "Recovered %s pending events from persistent storage",
                pending_events
            )
        logger.info("LogMind Collector started")

        collection_task = asyncio.create_task(self.collect_logs())
        export_task = asyncio.create_task(self.export_logs())

        try:
            await self.shutdown_event.wait()

        finally:
            logger.info("Starting collector shutdown")

            # Stop new collection and normal exporting.
            self.running = False

            collection_task.cancel()

            await asyncio.gather(
                collection_task,
                return_exceptions=True
            )

            # Let the normal exporter finish its current operation.
            try:
                await asyncio.wait_for(
                    export_task,
                    timeout=settings.SHUTDOWN_TIMEOUT
                )
            except asyncio.TimeoutError:
                logger.warning("Exporter shutdown timed out")
                export_task.cancel()
                await asyncio.gather(
                    export_task,
                    return_exceptions=True
                )

            # Try to deliver anything still buffered.
            try:
                await asyncio.wait_for(
                    self.flush_buffer(),
                    timeout=settings.SHUTDOWN_TIMEOUT
                )
            except asyncio.TimeoutError:
                logger.error("Buffer flush timed out")

            await self.exporter.close()
            self.buffer.close()

            logger.info("LogMind Collector stopped")

    async def stop(self):
        """Request graceful shutdown."""
        logger.info("Shutdown requested")
        self.shutdown_event.set()

    def get_health_snapshot(self) -> dict:
        return self.metrics.get_snapshot(
            buffer_size=self.buffer.size
        )

async def main():
    collector = LogCollector()

    try:
        await collector.start()
    except KeyboardInterrupt:
        await collector.stop()


if __name__ == "__main__":
    asyncio.run(main())
