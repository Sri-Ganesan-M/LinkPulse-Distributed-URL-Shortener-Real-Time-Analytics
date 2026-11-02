from datetime import datetime, timezone
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


class ClickEvent(BaseModel):

    event_id: UUID = Field(default_factory=uuid4)

    event_type: str = "url_click"

    short_code: str

    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )