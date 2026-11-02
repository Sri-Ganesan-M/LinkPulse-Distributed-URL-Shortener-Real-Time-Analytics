from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from url_shorten_project.infrastructure.database.model import ClickEventRecord
from url_shorten_project.schemas.click_event import ClickEvent


async def save_click_event(
    db: AsyncSession,
    event: ClickEvent
) -> bool:

    statement = (
        insert(ClickEventRecord)
        .values(
            event_id=event.event_id,
            event_type=event.event_type,
            short_code=event.short_code,
            event_timestamp=event.timestamp
        )
        .on_conflict_do_nothing(
            index_elements=["event_id"]
        )
        .returning(ClickEventRecord.event_id)
    )

    result = await db.execute(statement)

    inserted_event = result.scalar_one_or_none()

    await db.commit()

    return inserted_event is not None