import json

from redis.asyncio import Redis

CACHE_TTL = 3600


async def get_cached_url(
    redis: Redis,
    short_code: str
) -> dict | None:

    key = f"url:{short_code}"

    cached_data = await redis.get(key)

    if cached_data is None:
        return None

    return json.loads(cached_data)


async def cache_url(
    redis: Redis,
    short_code: str,
    url_data: dict
) -> None:

    key = f"url:{short_code}"

    await redis.set(
        key,
        json.dumps(url_data),
        ex=CACHE_TTL
    )