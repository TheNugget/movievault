"""initial movievault schema

Revision ID: 20261217_0001
Revises:
"""
from alembic import op
from sqlalchemy import Integer, MetaData, Table, UniqueConstraint

from app.db import Base
from app import models  # noqa: F401

revision = "20261217_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    metadata = MetaData()
    omitted_columns = {
        "title_aliases": {"source_external_key"},
        "credits": {"source_external_key"},
        "import_jobs": {
            "snapshot_size",
            "batch_size",
            "records_total",
            "current_line",
            "current_byte_offset",
            "records_per_second",
        },
        "import_errors": {"raw_data"},
    }
    omitted_unique_constraints = {
        "title_aliases": {("title_id", "source_external_key")},
        "credits": {("source_id", "source_external_key")},
        "characters": {("source_id", "source_external_key")},
        "character_appearances": {("credit_id", "character_id")},
    }
    for source_table in Base.metadata.sorted_tables:
        if source_table.name == "dataset_import_settings":
            continue
        columns = []
        for source_column in source_table.columns:
            if source_column.name in omitted_columns.get(source_table.name, set()):
                continue
            column = source_column._copy()
            if source_table.name == "import_checkpoints" and column.name in {"line_number", "byte_offset"}:
                column.type = Integer()
            if source_table.name == "import_errors" and column.name == "line_number":
                column.type = Integer()
            columns.append(column)
        target_table = Table(source_table.name, metadata, *columns)
        for constraint in source_table.constraints:
            if not isinstance(constraint, UniqueConstraint):
                continue
            names = tuple(column.name for column in constraint.columns)
            if len(names) == 1 or names in omitted_unique_constraints.get(source_table.name, set()):
                continue
            target_table.append_constraint(
                UniqueConstraint(*names, name=constraint.name)
            )
    metadata.create_all(bind)


def downgrade() -> None:
    bind = op.get_bind()
    Base.metadata.drop_all(bind)
