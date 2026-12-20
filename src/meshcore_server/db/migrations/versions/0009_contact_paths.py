"""contact_paths – víc tras ke kontaktu a jejich úspěšnost

Revision ID: 0009
Revises: 0008
Create Date: 2026-12-20 12:00:00
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from meshcore_server.db.types import BigIntPK, UTCDateTime


revision: str = '0009'
down_revision: Union[str, None] = '0008'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        'contact_paths',
        sa.Column('id', BigIntPK, autoincrement=True, nullable=False),
        sa.Column('contact_key', sa.String(length=64), nullable=False),
        sa.Column('path', sa.String(length=255), nullable=False),
        sa.Column('hops', sa.Integer(), nullable=False),
        sa.Column('hash_size', sa.Integer(), nullable=False),
        sa.Column('source', sa.String(length=16), nullable=False),
        sa.Column('sent', sa.Integer(), nullable=False),
        sa.Column('acked', sa.Integer(), nullable=False),
        sa.Column('fail_streak', sa.Integer(), nullable=False),
        sa.Column('first_seen_at', UTCDateTime(), nullable=False),
        sa.Column('last_seen_at', UTCDateTime(), nullable=False),
        sa.Column('last_ok_at', UTCDateTime(), nullable=True),
        sa.Column('last_fail_at', UTCDateTime(), nullable=True),
        sa.PrimaryKeyConstraint('id'),
        mysql_charset='utf8mb4', mysql_collate='utf8mb4_unicode_ci', mysql_engine='InnoDB',
    )
    op.create_index('ux_contact_paths', 'contact_paths', ['contact_key', 'hash_size', 'path'], unique=True)


def downgrade() -> None:
    op.drop_table('contact_paths')
