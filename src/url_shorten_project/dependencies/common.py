from url_shorten_project.core.config import Settings, get_settings
from typing import Annotated

from fastapi import Depends

from sqlalchemy.ext.asyncio import AsyncSession

from url_shorten_project.infrastructure.database.session import get_db


DatabaseSession = Annotated[
    AsyncSession,
    Depends(get_db)
]

def get_app_settings() -> Settings:

    return get_settings()