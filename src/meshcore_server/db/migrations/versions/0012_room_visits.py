"""room_visits – zachycená přihlášení k místnostem

Revision ID: 0012
Revises: 0011
Create Date: 2026-12-22 12:00:00
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from meshcore_server.db.types import UTCDateTime


revision: str = '0012'
down_revision: Union[str, None] = '0011'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'room_visits',
        sa.Column('room_hash', sa.String(length=2), nullable=False),
        sa.Column('contact_key', sa.String(length=64), nullable=False),
        sa.Column('first_at', UTCDateTime(), nullable=False),
        sa.Column('last_at', UTCDateTime(), nullable=False),
        sa.Column('count', sa.Integer(), nullable=False),
        sa.Column('via', sa.String(length=64), nullable=True),
        sa.PrimaryKeyConstraint('room_hash', 'contact_key'),
        mysql_charset='utf8mb4', mysql_collate='utf8mb4_unicode_ci', mysql_engine='InnoDB',
    )


def downgrade() -> None:
    op.drop_table('room_visits')
