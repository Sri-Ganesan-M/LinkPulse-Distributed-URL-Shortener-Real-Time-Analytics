from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine
)

from url_shorten_project.core.config import get_settings
from url_shorten_project.core.sqlalchemy_tracing import instrument_async_engine


settings = get_settings()


engine = create_async_engine(
    settings.DATABASE_URL,

    echo=settings.DEBUG,

    pool_size=10,

    max_overflow=20,

    pool_timeout=30,

    pool_recycle=1800
)

instrument_async_engine(engine)


AsyncSessionLocal = async_sessionmaker(
    bind=engine,

    class_=AsyncSession,

    expire_on_commit=False
)


async def get_db():

    async with AsyncSessionLocal() as session:

        yield session
