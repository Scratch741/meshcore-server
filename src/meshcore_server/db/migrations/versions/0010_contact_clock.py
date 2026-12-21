"""contact clock – odchylka hodin uzlu podle posledního zachyceného advertu

Revision ID: 0010
Revises: 0009
Create Date: 2026-12-21 15:00:00
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from meshcore_server.db.types import UTCDateTime


revision: str = '0010'
down_revision: Union[str, None] = '0009'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('contacts', schema=None) as batch_op:
        batch_op.add_column(sa.Column('clock_offset', sa.Integer(), nullable=True))
        batch_op.add_column(sa.Column('clock_at', UTCDateTime(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table('contacts', schema=None) as batch_op:
        batch_op.drop_column('clock_at')
        batch_op.drop_column('clock_offset')
