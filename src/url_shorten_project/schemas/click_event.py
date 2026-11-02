from datetime import datetime, timezone
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, ConfigDict


class ClickEvent(BaseModel):

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(
        default_factory=uuid4
    )

    event_type: Literal["url_click"] = "url_click"

    short_code: str = Field(
        min_length=1,
        max_length=16
    )

    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )