"""create url id sequence

Revision ID: f664104a5475
Revises: 25c8e6475a1e
Create Date: 2026-11-02 22:33:15.840683

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'f664104a5475'
down_revision: Union[str, Sequence[str], None] = '25c8e6475a1e'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:

    op.execute("""
        CREATE SEQUENCE IF NOT EXISTS url_id_sequence
        START WITH 1
        INCREMENT BY 1
        CACHE 100
    """)


def downgrade() -> None:

    op.execute("""
        DROP SEQUENCE IF EXISTS url_id_sequence
    """)