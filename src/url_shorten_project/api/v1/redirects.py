import json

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


router = APIRouter(tags=["Redirects"])


@router.get("/{short_code}")
async def redirect_url(
    short_code: str,
    db: DatabaseSession
):

    # Step 1: Check Redis
    cached_url = await get_cached_url(
        redis=redis_client,
        short_code=short_code
    )

    if cached_url is not None:
        print(f"CACHE HIT: {short_code}")
        original_url = cached_url["original_url"]
        is_active = cached_url["is_active"]
        expires_at = cached_url["expires_at"]

    else:
        print(f"CACHE MISS: {short_code}")
        # Step 2: Cache miss - query PostgreSQL
        url = await get_url_by_code(
            db=db,
            short_code=short_code
        )

        if url is None:
            raise HTTPException(
                status_code=404,
                detail="Short URL not found"
            )

        original_url = url.original_url
        is_active = url.is_active

        expires_at = (
            url.expires_at.isoformat()
            if url.expires_at is not None
            else None
        )

        # Step 3: Cache the result
        await cache_url(
            redis=redis_client,
            short_code=short_code,
            url_data={
                "original_url": original_url,
                "is_active": is_active,
                "expires_at": expires_at
            }
        )

    # Step 4: Validate URL state
    if not is_active:
        raise HTTPException(
            status_code=410,
            detail="This short URL is no longer active"
        )

    if expires_at is not None:

        expiry_datetime = datetime.fromisoformat(expires_at)

        if expiry_datetime <= datetime.now(timezone.utc):
            raise HTTPException(
                status_code=410,
                detail="This short URL has expired"
            )

    # Step 5: Redirect
    return RedirectResponse(
        url=original_url,
        status_code=307
    )