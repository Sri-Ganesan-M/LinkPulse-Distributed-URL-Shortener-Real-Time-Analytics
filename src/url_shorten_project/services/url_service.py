from datetime import datetime, timezone

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from url_shorten_project.algorithms.base62 import encode
from url_shorten_project.algorithms.id_generator import generate_id
from url_shorten_project.infrastructure.database.model import URL
from url_shorten_project.repositories.url_repository import create_url
from url_shorten_project.core.metrics import URLS_CREATED
from url_shorten_project.core.tracing import get_tracer, traced_operation

async def create_short_url(
    db: AsyncSession,
    original_url: str,
    expires_at: datetime | None = None
) -> URL:

    with get_tracer().start_as_current_span("Validate URL") as span:
        span.set_attribute("app.component", "url_service")
        span.set_attribute("app.operation", "validate_url")
        if expires_at is not None:
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            if expires_at <= datetime.now(timezone.utc):
                span.set_attribute("url.status", "invalid_expiration")
                raise HTTPException(
                    status_code=400,
                    detail="Expiration date must be in the future"
                )

    try:
        async with traced_operation(
            "Generate Short Code",
            component="url_service",
            attributes={"app.operation": "generate_short_code"},
        ):
            identifier = await generate_id(db)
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
        URLS_CREATED.inc()
        return created_url

    except Exception:
        await db.rollback()
        raise
