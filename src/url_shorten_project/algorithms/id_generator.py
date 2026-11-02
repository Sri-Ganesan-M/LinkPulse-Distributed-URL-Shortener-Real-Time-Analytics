from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from url_shorten_project.algorithms.base62 import encode


async def generate_id(session: AsyncSession) -> int:

    result = await session.execute(
        text("SELECT nextval('url_id_sequence')")
    )

    return result.scalar_one()


async def generate_short_code(
    session: AsyncSession
) -> str:

    identifier = await generate_id(session)

    return encode(identifier)