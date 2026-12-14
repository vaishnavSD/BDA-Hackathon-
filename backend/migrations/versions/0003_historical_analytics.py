"""Add idempotent hourly analytical serving tables."""

from alembic import op
import sqlalchemy as sa

revision = "0003_historical_analytics"
down_revision = "0002_plants"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "factorypulse_telemetry_hourly",
        sa.Column("plant_id", sa.String(), nullable=False),
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("telemetry_events", sa.BigInteger(), nullable=False),
        sa.Column("fault_events", sa.BigInteger(), nullable=False),
        sa.Column("avg_temperature_c", sa.Float(), nullable=True),
        sa.Column("max_temperature_c", sa.Float(), nullable=True),
        sa.Column("avg_vibration_mm_s", sa.Float(), nullable=True),
        sa.Column("avg_health", sa.Float(), nullable=True),
        sa.PrimaryKeyConstraint("plant_id", "window_start"),
    )
    op.create_table(
        "factorypulse_production_hourly",
        sa.Column("plant_id", sa.String(), nullable=False),
        sa.Column("window_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("event_count", sa.BigInteger(), nullable=False),
        sa.Column("total_quantity", sa.BigInteger(), nullable=True),
        sa.Column("rejected_quantity", sa.BigInteger(), nullable=True),
        sa.PrimaryKeyConstraint("plant_id", "window_start"),
    )


def downgrade() -> None:
    raise RuntimeError("Destructive downgrade disabled to protect analytical history.")
