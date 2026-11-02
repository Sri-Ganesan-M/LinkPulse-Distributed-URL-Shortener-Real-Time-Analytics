import json
import logging
import math

from datetime import datetime, timezone

from redis.asyncio import Redis
from redis.exceptions import RedisError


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

        cached_data = await redis.get(key)

        if cached_data is None:
            return None

        return json.loads(cached_data)

    except (RedisError, json.JSONDecodeError):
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

        await redis.set(
            key,
            json.dumps(url_data),
            ex=ttl
        )

    except (RedisError, ValueError):
        logger.exception(
            "Failed to cache URL: %s",
            short_code
        )


async def invalidate_cached_url(
    redis: Redis,
    short_code: str
) -> None:

    try:
        await redis.delete(f"url:{short_code}")

    except RedisError:
        logger.exception(
            "Failed to invalidate cache: %s",
            short_code
        )