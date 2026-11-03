from datetime import datetime, timezone

from url_shorten_project.schemas.click_event import ClickEvent


async def insert_click_event(client, event: ClickEvent):

    await client.insert(
        "click_events",
        [
            [
                event.event_id,
                event.event_type,
                event.short_code,
                event.timestamp.astimezone(timezone.utc),
                datetime.now(timezone.utc),
            ]
        ],
        column_names=[
            "event_id",
            "event_type",
            "short_code",
            "event_timestamp",
            "consumed_at",
        ],
    )