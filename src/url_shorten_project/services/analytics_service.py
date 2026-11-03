from url_shorten_project.repositories.analytics_repository import (
    get_url_analytics,
    get_top_urls,
    get_hourly_analytics,
    get_analytics_overview,
)


async def fetch_url_analytics(client, short_code: str):
    return await get_url_analytics(client, short_code)


async def fetch_top_urls(client, limit: int = 10):
    return await get_top_urls(client, limit)


async def fetch_hourly_analytics(client, short_code: str | None = None):
    return await get_hourly_analytics(client, short_code)


async def fetch_analytics_overview(client):
    return await get_analytics_overview(client)