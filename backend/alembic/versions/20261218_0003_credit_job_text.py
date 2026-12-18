"""Allow full IMDb credit job descriptions.

Revision ID: 20261218_0003
Revises: 20261217_0002
"""
from alembic import op
import sqlalchemy as sa

revision = "20261218_0003"
down_revision = "20261217_0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column("credits", "job", existing_type=sa.String(length=200), type_=sa.Text())


def downgrade() -> None:
    op.alter_column("credits", "job", existing_type=sa.Text(), type_=sa.String(length=200))
