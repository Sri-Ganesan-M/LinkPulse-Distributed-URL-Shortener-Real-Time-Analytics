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
from prometheus_fastapi_instrumentator import Instrumentator, metrics
from url_shorten_project.core.tracing import configure_tracing, shutdown_tracing

setup_logging()

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):

    logger.info("Starting LinkPulse application")
    try:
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
    finally:
        logger.info("Shutting down LinkPulse application")
        try:
            await close_redis()
        finally:
            try:
                await click_event_publisher.stop()
            finally:
                try:
                    await engine.dispose()
                finally:
                    tracer_provider = getattr(app.state, "tracer_provider", None)
                    if tracer_provider:
                        shutdown_tracing(tracer_provider)


def create_application() -> FastAPI:

    settings = get_settings()

    app = FastAPI(
        title=settings.APP_NAME,
        version=settings.APP_VERSION,
        debug=settings.DEBUG,
        lifespan=lifespan
    )
    Instrumentator().add(metrics.default()).instrument(app).expose(
    app,
    endpoint="/metrics",
    include_in_schema=False,
    )
    tracer_provider = configure_tracing(app)

    # Store provider for graceful shutdown

    app.state.tracer_provider = tracer_provider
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
