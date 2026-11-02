from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    String,
    Text
)

from sqlalchemy.orm import Mapped, mapped_column

from url_shorten_project.infrastructure.database.base import Base

from uuid import UUID

from sqlalchemy.dialects.postgresql import UUID as PG_UUID
class URL(Base):

    __tablename__ = "urls"

    id: Mapped[int] = mapped_column(
        BigInteger,
        primary_key=True,
        autoincrement=True
    )

    short_code: Mapped[str] = mapped_column(
        String(16),
        unique=True,
        nullable=False,
        index=True
    )

    original_url: Mapped[str] = mapped_column(
        Text,
        nullable=False
    )

    is_active: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        nullable=False
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False
    )

    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True
    )


class ClickEventRecord(Base):

    __tablename__ = "click_events"

    event_id: Mapped[UUID] = mapped_column(

        PG_UUID(as_uuid=True),

        primary_key=True

    )

    event_type: Mapped[str] = mapped_column(

        String(32),

        nullable=False

    )

    short_code: Mapped[str] = mapped_column(

        String(16),

        nullable=False,

        index=True

    )

    event_timestamp: Mapped[datetime] = mapped_column(

        DateTime(timezone=True),

        nullable=False

    )

    consumed_at: Mapped[datetime] = mapped_column(

        DateTime(timezone=True),

        default=lambda: datetime.now(timezone.utc),

        nullable=False

    )