from fastapi import APIRouter, HTTPException, Query

from url_shorten_project.infrastructure.clickhouse.client import (
    create_clickhouse_client,
)

from url_shorten_project.services.analytics_service import (
    fetch_url_analytics,
    fetch_top_urls,
    fetch_hourly_analytics,
    fetch_analytics_overview,
)

router = APIRouter(
    prefix="/analytics",
    tags=["Analytics"],
)


@router.get("/top-urls")
async def top_urls(
    limit: int = Query(default=10, ge=1, le=100)
):

    client = await create_clickhouse_client()

    try:
        return {
            "results": await fetch_top_urls(client, limit)
        }
    finally:
        await client.close()


@router.get("/hourly")
async def hourly_analytics(
    short_code: str | None = None,
):

    client = await create_clickhouse_client()

    try:
        return {
            "results": await fetch_hourly_analytics(
                client,
                short_code,
            )
        }
    finally:
        await client.close()


@router.get("/overview")
async def analytics_overview():

    client = await create_clickhouse_client()

    try:
        return await fetch_analytics_overview(client)
    finally:
        await client.close()




@router.get("/{short_code}")
async def url_analytics(short_code: str):

    client = await create_clickhouse_client()

    try:
        return await fetch_url_analytics(client, short_code)
    finally:
        await client.close()

