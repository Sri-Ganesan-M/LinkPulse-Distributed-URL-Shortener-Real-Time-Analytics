from datetime import datetime, timezone

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from url_shorten_project.algorithms.base62 import encode
from url_shorten_project.algorithms.id_generator import generate_id
from url_shorten_project.infrastructure.database.model import URL
from url_shorten_project.repositories.url_repository import create_url

async def create_short_url(
    db: AsyncSession,
    original_url: str,
    expires_at: datetime | None = None
) -> URL:

    # Validate expiration date
    if expires_at is not None:

        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)

        if expires_at <= datetime.now(timezone.utc):
            raise HTTPException(
                status_code=400,
                detail="Expiration date must be in the future"
            )

    try:
        # Generate unique numeric ID
        identifier = await generate_id(db)

        # Convert numeric ID into Base62
        short_code = encode(identifier)

        # Create database object
        url = URL(
            id=identifier,
            short_code=short_code,
            original_url=original_url,
            expires_at=expires_at
        )

        # Save to PostgreSQL
        created_url = await create_url(db, url)

        return created_url

    except Exception:
        await db.rollback()
        raise