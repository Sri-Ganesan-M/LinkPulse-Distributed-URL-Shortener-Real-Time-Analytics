import json
import logging
import math

from datetime import datetime, timezone

from redis.asyncio import Redis
from redis.exceptions import RedisError
from url_shorten_project.core.metrics import CACHE_OPERATIONS
from url_shorten_project.core.tracing import traced_operation

logger = logging.getLogger(__name__)

DEFAULT_CACHE_TTL = 3600


def calculate_ttl(
    expires_at: datetime | None
) -> int:

    if expires_at is None:
        return DEFAULT_CACHE_TTL

    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(
            tzinfo=timezone.utc
        )

    remaining_seconds = (
        expires_at - datetime.now(timezone.utc)
    ).total_seconds()

    if remaining_seconds <= 0:
        return 0

    return min(
        DEFAULT_CACHE_TTL,
        math.ceil(remaining_seconds)
    )


async def get_cached_url(
    redis: Redis,
    short_code: str
) -> dict | None:

    try:
        key = f"url:{short_code}"

        async with traced_operation(
            "Redis GET",
            component="redis",
            attributes={"db.system": "redis", "db.operation": "GET"},
        ) as span:
            cached_data = await redis.get(key)
            span.set_attribute(
                "cache.result", "miss" if cached_data is None else "hit"
            )

        if cached_data is None:
            CACHE_OPERATIONS.labels(
                operation="get",
                result="miss"
            ).inc()

            return None

        CACHE_OPERATIONS.labels(
            operation="get",
            result="hit"
        ).inc()
        return json.loads(cached_data)

    except (RedisError, json.JSONDecodeError):

        CACHE_OPERATIONS.labels(
            operation="get",
            result="error"
        ).inc()

        logger.exception(
            "Failed to retrieve cached URL: %s",
            short_code
        )

        return None


async def cache_url(
    redis: Redis,
    short_code: str,
    url_data: dict
) -> None:

    try:
        expires_at = url_data.get("expires_at")

        expiry = (
            datetime.fromisoformat(expires_at)
            if expires_at is not None
            else None
        )

        ttl = calculate_ttl(expiry)

        if ttl <= 0:
            return

        key = f"url:{short_code}"

        async with traced_operation(
            "Redis SET",
            component="redis",
            attributes={"db.system": "redis", "db.operation": "SET"},
        ):
            await redis.set(key, json.dumps(url_data), ex=ttl)
        CACHE_OPERATIONS.labels(operation="set", result="success").inc()

    except (RedisError, ValueError):
        CACHE_OPERATIONS.labels(operation="set", result="error").inc()
        logger.exception(
            "Failed to cache URL: %s",
            short_code
        )


async def invalidate_cached_url(
    redis: Redis,
    short_code: str
) -> None:

    try:
        async with traced_operation(
            "Redis DELETE",
            component="redis",
            attributes={"db.system": "redis", "db.operation": "DEL"},
        ):
            await redis.delete(f"url:{short_code}")
        CACHE_OPERATIONS.labels(operation="delete", result="success").inc()

    except RedisError:
        CACHE_OPERATIONS.labels(operation="delete", result="error").inc()
        logger.exception(
            "Failed to invalidate cache: %s",
            short_code
        )
