"""Initial schemas and ORM tables (core, analytics, sys.alembic_version).

Revision ID: 20260330_000001
Revises:
Create Date: 2026-03-30

"""
from typing import Sequence, Union

from alembic import op

from src.models import Base  # noqa: F401 — register tables

revision: str = "20260330_000001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    # NamesNonReserve: create_all respects schema on each table
    Base.metadata.create_all(bind=bind)


def downgrade() -> None:
    bind = op.get_bind()
    Base.metadata.drop_all(bind=bind)
    # Keep sys schema for alembic_version; optional cleanup:
    op.execute("DROP SCHEMA IF EXISTS analytics CASCADE")
    op.execute("DROP SCHEMA IF EXISTS core CASCADE")
