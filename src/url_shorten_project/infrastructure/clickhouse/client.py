import clickhouse_connect

from url_shorten_project.core.config import get_settings
from url_shorten_project.core.tracing import traced_operation

settings = get_settings()


async def create_clickhouse_client():
    async with traced_operation(
        "ClickHouse Connect",
        component="clickhouse",
        attributes={"db.system": "clickhouse"},
    ):
        client = await clickhouse_connect.get_async_client(
            host=settings.CLICKHOUSE_HOST,
            port=settings.CLICKHOUSE_PORT,
            username=settings.CLICKHOUSE_USERNAME,
            password=settings.CLICKHOUSE_PASSWORD,
            database=settings.CLICKHOUSE_DATABASE,
        )

    return client
