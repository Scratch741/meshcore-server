"""message delivery – odložené doručování soukromých zpráv

Revision ID: 0011
Revises: 0010
Create Date: 2026-12-22 03:00:00
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from meshcore_server.db.types import UTCDateTime


revision: str = '0011'
down_revision: Union[str, None] = '0010'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('messages', schema=None) as batch_op:
        batch_op.add_column(sa.Column('delivery', sa.String(length=16), nullable=True))
        batch_op.add_column(sa.Column('next_try_at', UTCDateTime(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table('messages', schema=None) as batch_op:
        batch_op.drop_column('next_try_at')
        batch_op.drop_column('delivery')
