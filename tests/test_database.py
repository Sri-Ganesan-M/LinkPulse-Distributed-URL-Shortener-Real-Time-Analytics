import pytest

from sqlalchemy import text

from url_shorten_project.infrastructure.database.session import (
    AsyncSessionLocal
)


@pytest.mark.asyncio
async def test_database_connection():

    async with AsyncSessionLocal() as session:

        result = await session.execute(
            text("SELECT 1")
        )

        assert result.scalar_one() == 1