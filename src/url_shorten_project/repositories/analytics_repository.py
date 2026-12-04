from url_shorten_project.core.tracing import traced_operation


async def get_url_analytics(client, short_code: str):

    query = """
        SELECT
            uniqExact(event_id) AS total_clicks,
            min(event_timestamp) AS first_click,
            max(event_timestamp) AS last_click
        FROM click_events
        WHERE short_code = {short_code:String}
    """

    async with traced_operation(
        "ClickHouse SELECT",
        component="clickhouse",
        attributes={"db.system": "clickhouse", "db.operation": "SELECT", "db.sql.table": "click_events"},
    ):
        result = await client.query(query, parameters={"short_code": short_code})

    row = result.result_rows[0]

    return {
        "short_code": short_code,
        "total_clicks": row[0],
        "first_click": row[1],
        "last_click": row[2],
    }


async def get_top_urls(client, limit: int = 10):

    query = """
        SELECT
            short_code,
            uniqExact(event_id) AS total_clicks
        FROM click_events
        GROUP BY short_code
        ORDER BY total_clicks DESC
        LIMIT {limit:UInt32}
    """

    async with traced_operation(
        "ClickHouse SELECT",
        component="clickhouse",
        attributes={"db.system": "clickhouse", "db.operation": "SELECT", "db.sql.table": "click_events"},
    ):
        result = await client.query(query, parameters={"limit": limit})

    return [
        {
            "short_code": row[0],
            "total_clicks": row[1],
        }
        for row in result.result_rows
    ]


async def get_hourly_analytics(client, short_code: str | None = None):

    query = """
        SELECT
            toStartOfHour(event_timestamp) AS hour,
            uniqExact(event_id) AS total_clicks
        FROM click_events
        WHERE
            {short_code:String} = ''
            OR short_code = {short_code:String}
        GROUP BY hour
        ORDER BY hour
    """

    async with traced_operation(
        "ClickHouse SELECT",
        component="clickhouse",
        attributes={"db.system": "clickhouse", "db.operation": "SELECT", "db.sql.table": "click_events"},
    ):
        result = await client.query(query, parameters={"short_code": short_code or ""})

    return [
        {
            "hour": row[0],
            "total_clicks": row[1],
        }
        for row in result.result_rows
    ]


async def get_analytics_overview(client):

    query = """
        SELECT
            uniqExact(event_id) AS total_clicks,
            uniqExact(short_code) AS unique_urls,
            uniqExact(toStartOfHour(event_timestamp)) AS active_hours
        FROM click_events
    """

    async with traced_operation(
        "ClickHouse SELECT",
        component="clickhouse",
        attributes={"db.system": "clickhouse", "db.operation": "SELECT", "db.sql.table": "click_events"},
    ):
        result = await client.query(query)

    row = result.result_rows[0]

    return {
        "total_clicks": row[0],
        "unique_urls": row[1],
        "active_hours": row[2],
    }
