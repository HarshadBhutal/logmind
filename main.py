
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from config import settings
from logger import get_logger
from collector.storage import SQLiteLogStorage
from db.es import connect_es, close_es, get_es
from db.index import create_log_index, create_error_pattern_index
from controllers.collector_controller import router as collector_router
from controllers.ingestion_controller import router as ingestion_router
from controllers.log_query_controller import router as log_query_router
from controllers.error_pattern_controller import router as error_pattern_router
logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):

    logger.info("Starting LogMind")

    storage = SQLiteLogStorage(
        settings.COLLECTOR_BUFFER_DB_PATH
    )

    storage.initialize()
    app.state.collector_storage = storage

    await connect_es()

    try:
        es = get_es()
        await create_log_index(es)
        await create_error_pattern_index(es)

        yield

    finally:
        storage.close()
        await close_es()

        logger.info("Shutting down LogMind")


app = FastAPI(
    title=settings.APP_NAME,
    debug=settings.DEBUG,
    lifespan=lifespan
)


# Register API controllers
app.include_router(ingestion_router)
app.include_router(collector_router)
app.include_router(log_query_router)
app.include_router(error_pattern_router)


@app.get("/health")
async def health():

    return {
        "status": "running",
        "application": settings.APP_NAME
    }


@app.get("/ready")
async def readiness():

    try:
        es = get_es()
        await es.info()

        return {
            "status": "ready",
            "elasticsearch": "connected"
        }

    except Exception:
        logger.exception("Readiness check failed")

        raise HTTPException(
            status_code=503,
            detail={
                "status": "not_ready",
                "elasticsearch": "unavailable"
            }
        )
