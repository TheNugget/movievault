"""add import batching, progress, and recovery fields

Revision ID: 20261217_0002
Revises: 20261217_0001
"""
from alembic import op
import sqlalchemy as sa

revision = "20261217_0002"
down_revision = "20261217_0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("import_jobs", sa.Column("snapshot_size", sa.BigInteger(), nullable=True))
    op.add_column("import_jobs", sa.Column("batch_size", sa.Integer(), server_default="5000", nullable=False))
    op.add_column("import_jobs", sa.Column("records_total", sa.BigInteger(), nullable=True))
    op.add_column("import_jobs", sa.Column("current_line", sa.BigInteger(), server_default="0", nullable=False))
    op.add_column("import_jobs", sa.Column("current_byte_offset", sa.BigInteger(), server_default="0", nullable=False))
    op.add_column("import_jobs", sa.Column("records_per_second", sa.Float(), nullable=True))
    op.alter_column("import_checkpoints", "line_number", type_=sa.BigInteger(), existing_type=sa.Integer())
    op.alter_column("import_checkpoints", "byte_offset", type_=sa.BigInteger(), existing_type=sa.Integer())
    op.alter_column("import_errors", "line_number", type_=sa.BigInteger(), existing_type=sa.Integer())
    op.add_column("import_errors", sa.Column("raw_data", sa.Text(), nullable=True))
    op.add_column("title_aliases", sa.Column("source_external_key", sa.String(length=100), nullable=True))
    op.create_unique_constraint(
        "uq_title_aliases_title_id_source_external_key",
        "title_aliases",
        ["title_id", "source_external_key"],
    )
    op.add_column("credits", sa.Column("source_external_key", sa.String(length=200), nullable=True))
    op.create_unique_constraint(
        "uq_credits_source_id_source_external_key",
        "credits",
        ["source_id", "source_external_key"],
    )
    op.create_unique_constraint(
        "uq_characters_source_id_source_external_key",
        "characters",
        ["source_id", "source_external_key"],
    )
    op.create_unique_constraint(
        "uq_character_appearances_credit_id_character_id",
        "character_appearances",
        ["credit_id", "character_id"],
    )
    op.create_table(
        "dataset_import_settings",
        sa.Column("dataset_name", sa.String(length=100), primary_key=True),
        sa.Column("batch_size", sa.Integer(), server_default="5000", nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.execute(
        "UPDATE import_jobs SET finished_at = COALESCE(finished_at, updated_at, now()) "
        "WHERE status = 'cancelled' AND finished_at IS NULL"
    )


def downgrade() -> None:
    op.drop_table("dataset_import_settings")
    op.drop_constraint(
        "uq_character_appearances_credit_id_character_id",
        "character_appearances",
        type_="unique",
    )
    op.drop_constraint(
        "uq_characters_source_id_source_external_key",
        "characters",
        type_="unique",
    )
    op.drop_constraint("uq_credits_source_id_source_external_key", "credits", type_="unique")
    op.drop_column("credits", "source_external_key")
    op.drop_constraint(
        "uq_title_aliases_title_id_source_external_key",
        "title_aliases",
        type_="unique",
    )
    op.drop_column("title_aliases", "source_external_key")
    op.drop_column("import_errors", "raw_data")
    op.alter_column("import_errors", "line_number", type_=sa.Integer(), existing_type=sa.BigInteger())
    op.alter_column("import_checkpoints", "byte_offset", type_=sa.Integer(), existing_type=sa.BigInteger())
    op.alter_column("import_checkpoints", "line_number", type_=sa.Integer(), existing_type=sa.BigInteger())
    op.drop_column("import_jobs", "records_per_second")
    op.drop_column("import_jobs", "current_byte_offset")
    op.drop_column("import_jobs", "current_line")
    op.drop_column("import_jobs", "records_total")
    op.drop_column("import_jobs", "batch_size")
    op.drop_column("import_jobs", "snapshot_size")
