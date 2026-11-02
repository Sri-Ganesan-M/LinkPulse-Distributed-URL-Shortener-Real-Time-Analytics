import logging

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from url_shorten_project.api.router import api_router
from url_shorten_project.core.config import get_settings
from url_shorten_project.core.logging import setup_logging
from url_shorten_project.core.exceptions import LinkPulseException
from url_shorten_project.infrastructure.database.session import engine
from url_shorten_project.api.v1.redirects import router as redirect_router
from url_shorten_project.infrastructure.redis.client import (redis_client,close_redis)
from url_shorten_project.infrastructure.kafka.producer import (click_event_publisher)

setup_logging()

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):

    logger.info("Starting LinkPulse application")
    try:

        await click_event_publisher.start()
        logger.info("Starting kafka and establishing connection...")
    except Exception:
        logger.exception("Kafka connection failed")

    try:

        await redis_client.ping()

        logger.info("Redis connection established")

    except Exception:

        logger.exception("Redis connection failed")

        raise

    yield

    logger.info("Shutting down LinkPulse application")

    await close_redis()
    await click_event_publisher.stop()
    await engine.dispose()


def create_application() -> FastAPI:

    settings = get_settings()

    app = FastAPI(
        title=settings.APP_NAME,
        version=settings.APP_VERSION,
        debug=settings.DEBUG,
        lifespan=lifespan
    )

    app.include_router(
        api_router,
        prefix=settings.API_V1_PREFIX
    )
    app.include_router(redirect_router)

    @app.get("/", tags=["Root"])
    async def root():

        return {
            "message": "Welcome to LinkPulse",
            "version": settings.APP_VERSION,
            "status": "running"
        }

    @app.exception_handler(LinkPulseException)
    async def linkpulse_exception_handler(
        request: Request,
        exc: LinkPulseException
    ):

        logger.warning(
            "Application error: %s",
            exc.message
        )

        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": exc.message,
                "status_code": exc.status_code
            }
        )

    return app


app = create_application()