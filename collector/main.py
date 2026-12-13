
import asyncio
import logging
from datetime import datetime, timezone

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

        self.storage = buffer_storage or SQLiteLogStorage(
            settings.BUFFER_DB_PATH
        )
        self.storage.initialize()

        self.buffer = LogBuffer(
            capacity=settings.BUFFER_CAPACITY,
            storage=self.storage
        )

        self.exporter = LogExporter()

        self.metrics = CollectorMetrics(
            initial_data=self.storage.get_collector_metrics()
        )

        self.running = False
        self.shutdown_event = asyncio.Event()

        self.started_at = None
        self.heartbeat_interval = 5

    async def collect_logs(self):
        """Read, parse, and buffer incoming log lines."""

        try:
            async for raw_line in self.reader.read_lines():
                if not self.running:
                    break

                event = self.parser.parse(raw_line)

                if event is None:
                    logger.warning("Skipping invalid log line")
                    continue

                if self.buffer.add(event):
                    self.metrics.record_collected()
                else:
                    # A duplicate is ignored, not dropped.
                    if not self.storage.contains_event(
                        event["event_id"]
                    ):
                        self.metrics.record_dropped()

                self._persist_metrics()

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
                str(event["event_id"]) for event in batch
            } - failed_ids

            self.metrics.record_failed(len(failed_ids))

            acknowledged = self._acknowledge_successful_events(
                successful_ids
            )

            self.metrics.record_exported(acknowledged)
            self._persist_metrics()

            logger.info(
                "Exported %s events; %s events remain in buffer",
                acknowledged,
                self.buffer.size
            )

            if failed_ids:
                await asyncio.sleep(settings.RETRY_BACKOFF)

    def _acknowledge_successful_events(
        self,
        successful_ids: set[str]
    ) -> int:
        """Acknowledge delivered events or raise on inconsistency."""

        if not successful_ids:
            return 0

        acknowledged = self.buffer.acknowledge_ids(successful_ids)

        if acknowledged != len(successful_ids):
            raise RuntimeError(
                "Acknowledgement mismatch: expected "
                f"{len(successful_ids)}, acknowledged {acknowledged}"
            )

        return acknowledged

    async def flush_buffer(self):
        """Attempt to export remaining events during shutdown."""

        logger.info("Flushing remaining buffered events")

        try:
            while self.buffer.size > 0:
                batch = self.buffer.peek_batch(settings.BATCH_SIZE)

                if not batch:
                    break

                failed_ids = await self.exporter.send_batch(batch)

                if failed_ids is None:
                    self.metrics.record_failed(len(batch))
                    logger.error(
                        "Unable to export remaining buffered events"
                    )
                    break

                successful_ids = {
                    str(event["event_id"]) for event in batch
                } - failed_ids

                self.metrics.record_failed(len(failed_ids))

                acknowledged = self._acknowledge_successful_events(
                    successful_ids
                )

                self.metrics.record_exported(acknowledged)

                logger.info("Flushed %s events", acknowledged)

                if failed_ids:
                    logger.error(
                        "%s events could not be delivered during shutdown",
                        len(failed_ids)
                    )
                    break

                if not successful_ids:
                    logger.error(
                        "No events were acknowledged during buffer flush"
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
        """Start collector tasks and supervise their lifecycle."""

        if self.running:
            raise RuntimeError("Collector is already running")

        self.started_at = datetime.now(timezone.utc)
        self.running = True
        self._persist_metrics()

        pending_events = self.buffer.size

        if pending_events:
            logger.info(
                "Recovered %s pending events from persistent storage",
                pending_events
            )

        logger.info("LogMind Collector started")

        collection_task = asyncio.create_task(self.collect_logs())
        export_task = asyncio.create_task(self.export_logs())
        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        shutdown_task = asyncio.create_task(self.shutdown_event.wait())

        background_tasks = {
            collection_task,
            export_task,
            heartbeat_task
        }

        try:
            done, _ = await asyncio.wait(
                background_tasks | {shutdown_task},
                return_when=asyncio.FIRST_COMPLETED
            )

            if shutdown_task not in done:
                for task in done:
                    if task.cancelled():
                        logger.error(
                            "Collector background task was unexpectedly cancelled"
                        )
                    else:
                        exception = task.exception()

                        if exception:
                            logger.error(
                                "Collector background task failed",
                                exc_info=(
                                    type(exception),
                                    exception,
                                    exception.__traceback__
                                )
                            )
                        else:
                            logger.error(
                                "Collector background task exited unexpectedly"
                            )

                    break

        finally:
            logger.info("Starting collector shutdown")
            self.running = False

            for task in background_tasks:
                if not task.done():
                    task.cancel()

            if not shutdown_task.done():
                shutdown_task.cancel()

            await asyncio.gather(
                *background_tasks,
                shutdown_task,
                return_exceptions=True
            )

            try:
                await asyncio.wait_for(
                    self.flush_buffer(),
                    timeout=settings.SHUTDOWN_TIMEOUT
                )
            except asyncio.TimeoutError:
                logger.error("Buffer flush timed out")
            except Exception:
                logger.exception("Buffer flush failed")

            try:
                self._persist_metrics()
            except Exception:
                logger.exception(
                    "Failed to persist final collector metrics"
                )
            finally:
                try:
                    await self.exporter.close()
                except Exception:
                    logger.exception("Failed to close exporter")
                finally:
                    try:
                        self.buffer.close()
                    except Exception:
                        logger.exception(
                            "Failed to close buffer storage"
                        )

            logger.info("LogMind Collector stopped")

    async def stop(self):
        """Request graceful shutdown."""

        logger.info("Shutdown requested")
        self.shutdown_event.set()

    def get_health_snapshot(self) -> dict:
        return self.metrics.get_snapshot(
            buffer_size=self.buffer.size
        )

    def _persist_metrics(self):
        now = datetime.now(timezone.utc).isoformat()

        snapshot = self.metrics.get_snapshot(
            buffer_size=self.buffer.size
        )

        snapshot.update({
            "status": "running" if self.running else "stopped",
            "started_at": (
                self.started_at.isoformat()
                if self.started_at
                else None
            ),
            "heartbeat_at": now,
            "updated_at": now,
        })

        self.storage.save_collector_metrics(snapshot)

    async def _heartbeat_loop(self):
        while self.running:
            self._persist_metrics()
            await asyncio.sleep(self.heartbeat_interval)


async def main():
    collector = LogCollector()
    await collector.start()


if __name__ == "__main__":
    asyncio.run(main())
