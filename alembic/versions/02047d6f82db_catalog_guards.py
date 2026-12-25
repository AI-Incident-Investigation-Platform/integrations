"""catalog_guards

Revision ID: 02047d6f82db
Revises: a183ab921776
Create Date: 2026-12-25 12:28:51.510493

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = '02047d6f82db'
down_revision: Union[str, Sequence[str], None] = 'a183ab921776'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # На чистой БД первая ревизия уже создала таблицу из текущих metadata.
    op.create_table('catalog_guards',
    sa.Column('project_id', sa.Uuid(), nullable=False),
    sa.Column('kind', sa.String(length=16), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('revision', sa.Uuid(), nullable=False),
    sa.PrimaryKeyConstraint('project_id', 'kind', 'target_id', name=op.f('pk_catalog_guards')),
    if_not_exists=True,
    )


def downgrade() -> None:
    raise NotImplementedError("Удаление версий каталога нарушает защиту активных операций")
