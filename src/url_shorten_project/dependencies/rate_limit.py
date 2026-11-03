import logging

from fastapi import HTTPException, Request, Response
from redis.exceptions import RedisError

from url_shorten_project.core.config import get_settings
from url_shorten_project.infrastructure.redis.client import redis_client

logger = logging.getLogger(__name__)

settings = get_settings()


RATE_LIMIT_SCRIPT = """
local current = redis.call('INCR', KEYS[1])

if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end

local ttl = redis.call('TTL', KEYS[1])

return {current, ttl}
"""


async def rate_limit(request: Request, response: Response):

    client_ip = (
        request.client.host
        if request.client
        else "unknown"
    )

    endpoint = request.url.path

    redis_key = f"rate_limit:{client_ip}:{endpoint}"

    try:
        result = await redis_client.eval(
            RATE_LIMIT_SCRIPT,
            1,
            redis_key,
            settings.RATE_LIMIT_WINDOW_SECONDS,
        )

        current_requests = int(result[0])
        remaining_time = max(int(result[1]), 1)

    except RedisError:
        logger.exception("Redis rate limiter unavailable")

        # Fail open: allow the request if Redis is unavailable.
        # This preserves API availability but temporarily removes
        # rate-limit protection.
        return

    remaining_requests = max(
        settings.RATE_LIMIT_REQUESTS - current_requests,
        0,
    )

    response.headers["X-RateLimit-Limit"] = str(
        settings.RATE_LIMIT_REQUESTS
    )

    response.headers["X-RateLimit-Remaining"] = str(
        remaining_requests
    )

    if current_requests > settings.RATE_LIMIT_REQUESTS:

        logger.warning(
            "Rate limit exceeded | IP=%s | endpoint=%s",
            client_ip,
            endpoint,
        )

        raise HTTPException(
            status_code=429,
            detail="Too many requests. Please try again later.",
            headers={
                "Retry-After": str(remaining_time),
                "X-RateLimit-Limit": str(
                    settings.RATE_LIMIT_REQUESTS
                ),
                "X-RateLimit-Remaining": "0",
            },
        )