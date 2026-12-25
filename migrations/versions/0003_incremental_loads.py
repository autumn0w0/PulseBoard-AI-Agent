"""incremental loads

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-25 12:40:00

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = '0003'
down_revision: Union[str, Sequence[str], None] = '0002'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column('data_loads', sa.Column('mode', sa.String(length=20), server_default='replace', nullable=False))
    op.add_column('data_loads', sa.Column('rows_added', sa.BigInteger(), nullable=True))
    op.add_column('data_loads', sa.Column('rows_updated', sa.BigInteger(), nullable=True))


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column('data_loads', 'rows_updated')
    op.drop_column('data_loads', 'rows_added')
    op.drop_column('data_loads', 'mode')
