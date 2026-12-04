from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from url_shorten_project.infrastructure.database.model import URL
from url_shorten_project.core.tracing import traced_operation


async def create_url(
    db: AsyncSession,
    url: URL
) -> URL:
    async with traced_operation(
        "Persist Short URL",
        component="postgresql",
        attributes={"db.system": "postgresql", "app.operation": "create_short_url"},
    ):
        db.add(url)

        await db.commit()
        await db.refresh(url)

    return url


async def get_url_by_code(
    db: AsyncSession,
    short_code: str
) -> URL | None:

    query = select(URL).where(URL.short_code == short_code)

    async with traced_operation(
        "Database Fallback",
        component="postgresql",
        attributes={"db.system": "postgresql", "app.operation": "redirect_lookup"},
    ):
        result = await db.execute(query)

    return result.scalar_one_or_none()
