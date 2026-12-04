import asyncio
import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError
from url_shorten_project.core.tracing import traced_operation


logger = logging.getLogger(__name__)


async def acquire_cache_lock(
    redis: Redis,
    short_code: str,
    timeout: int = 5
) -> bool:

    lock_key = f"lock:url:{short_code}"

    try:
        for _ in range(timeout * 10):

            async with traced_operation(
                "Redis SET",
                component="redis",
                attributes={"db.system": "redis", "db.operation": "SET"},
            ):
                acquired = await redis.set(
                    lock_key,
                    "locked",
                    nx=True,
                    ex=timeout
                )

            if acquired:
                return True

            await asyncio.sleep(0.1)

        return False

    except RedisError:
        logger.exception(
            "Failed to acquire cache lock: %s",
            short_code
        )

        return False


async def release_cache_lock(
    redis: Redis,
    short_code: str
) -> None:

    lock_key = f"lock:url:{short_code}"

    try:
        async with traced_operation(
            "Redis DELETE",
            component="redis",
            attributes={"db.system": "redis", "db.operation": "DEL"},
        ):
            await redis.delete(lock_key)

    except RedisError:
        logger.exception(
            "Failed to release cache lock: %s",
            short_code
        )
