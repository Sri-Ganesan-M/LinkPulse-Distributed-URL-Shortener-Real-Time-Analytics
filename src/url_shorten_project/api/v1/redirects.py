import asyncio
import logging

from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException
from fastapi.responses import RedirectResponse

from url_shorten_project.dependencies.common import DatabaseSession
from url_shorten_project.infrastructure.redis.client import redis_client
from url_shorten_project.repositories.url_repository import get_url_by_code
from url_shorten_project.services.cache_service import (
    get_cached_url,
    cache_url
)
from url_shorten_project.services.cache_lock import (
    acquire_cache_lock,
    release_cache_lock
)
from url_shorten_project.infrastructure.kafka.producer import (
    click_event_publisher
)

from time import perf_counter

from url_shorten_project.core.metrics import (
    REDIRECTS_TOTAL,
    REDIRECT_DURATION,
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["Redirects"])


async def fetch_url_from_database(
    db,
    short_code: str
):

    url = await get_url_by_code(
        db=db,
        short_code=short_code
    )

    if url is None:
        return None

    return {
        "original_url": url.original_url,
        "is_active": url.is_active,
        "expires_at": (
            url.expires_at.isoformat()
            if url.expires_at
            else None
        )
    }


def validate_url_data(url_data: dict):

    if not url_data["is_active"]:
        raise HTTPException(
            status_code=410,
            detail="This short URL is no longer active"
        )

    expires_at = url_data["expires_at"]

    if expires_at:

        expiry_datetime = datetime.fromisoformat(
            expires_at
        )

        if expiry_datetime <= datetime.now(timezone.utc):
            raise HTTPException(
                status_code=410,
                detail="This short URL has expired"
            )


@router.get("/{short_code}")
async def redirect_url(
    short_code: str,
    db: DatabaseSession
):

    start_time = perf_counter()

    try:
        # 1. Try Redis first
        cached_url = await get_cached_url(
            redis_client,
            short_code
        )

        if cached_url is not None:

            logger.info(
                "Cache HIT for %s",
                short_code
            )

            url_data = cached_url

        else:

            logger.info(
                "Cache MISS for %s",
                short_code
            )

            # 2. Try acquiring a distributed lock
            lock_acquired = await acquire_cache_lock(
                redis_client,
                short_code
            )

            try:

                if lock_acquired:

                    # 3. Double-check cache after acquiring lock
                    cached_url = await get_cached_url(
                        redis_client,
                        short_code
                    )

                    if cached_url is not None:
                        url_data = cached_url

                    else:

                        # 4. Fetch from PostgreSQL
                        url_data = await fetch_url_from_database(
                            db,
                            short_code
                        )

                        if url_data is None:
                            raise HTTPException(
                                status_code=404,
                                detail="Short URL not found"
                            )

                        # 5. Populate Redis
                        await cache_url(
                            redis_client,
                            short_code,
                            url_data
                        )

                else:

                    # 6. Lock unavailable: wait briefly for cache population
                    for _ in range(10):

                        await asyncio.sleep(0.1)

                        cached_url = await get_cached_url(
                            redis_client,
                            short_code
                        )

                        if cached_url is not None:
                            break

                    if cached_url is not None:
                        url_data = cached_url

                    else:
                        # Fall back to PostgreSQL
                        url_data = await fetch_url_from_database(
                            db,
                            short_code
                        )

                        if url_data is None:
                            raise HTTPException(
                                status_code=404,
                                detail="Short URL not found"
                            )

            finally:

                if lock_acquired:
                    await release_cache_lock(
                        redis_client,
                        short_code
                    )

        # 7. Validate URL
        validate_url_data(url_data)

        # 8. Redirect
        # Enqueue analytics event without waiting for Kafka
        event_queued = click_event_publisher.enqueue(
            short_code=short_code
        )

        if not event_queued:
            logger.warning(
                "Analytics event was not queued for %s",
                short_code
            )

        # Redirect immediately
        return RedirectResponse(
            url=url_data["original_url"],
            status_code=307
        )
    except HTTPException as exc:

        if exc.status_code == 404:

            REDIRECTS_TOTAL.labels(result="not_found").inc()

        elif exc.status_code == 410:

            REDIRECTS_TOTAL.labels(result="expired_or_inactive").inc()

        else:

            REDIRECTS_TOTAL.labels(result="error").inc()

        raise

    except Exception:

        REDIRECTS_TOTAL.labels(result="error").inc()

        raise

    else:

        REDIRECTS_TOTAL.labels(result="success").inc()

    finally:

        REDIRECT_DURATION.observe(

            perf_counter() - start_time

        )