from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException
from fastapi.responses import RedirectResponse

from url_shorten_project.dependencies.common import DatabaseSession
from url_shorten_project.repositories.url_repository import get_url_by_code


router = APIRouter(tags=["Redirects"])


@router.get("/{short_code}")
async def redirect_url(
    short_code: str,
    db: DatabaseSession
):

    url = await get_url_by_code(
        db=db,
        short_code=short_code
    )

    # Check whether the short code exists
    if url is None:
        raise HTTPException(
            status_code=404,
            detail="Short URL not found"
        )

    # Check whether URL is active
    if not url.is_active:
        raise HTTPException(
            status_code=410,
            detail="This short URL is no longer active"
        )

    # Check expiration
    if (
        url.expires_at is not None
        and url.expires_at <= datetime.now(timezone.utc)
    ):
        raise HTTPException(
            status_code=410,
            detail="This short URL has expired"
        )

    # Redirect to original URL
    return RedirectResponse(
        url=url.original_url,
        status_code=307
    )