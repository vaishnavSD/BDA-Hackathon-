"""Create machine registry and documented telemetry tables."""

from alembic import op
import sqlalchemy as sa

revision = "0001_machine_telemetry"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "machines",
        sa.Column("machine_id", sa.String(), primary_key=True, nullable=False),
    )
    op.create_table(
        "machine_telemetry",
        sa.Column("event_id", sa.String(), primary_key=True, nullable=False),
        sa.Column("machine_id", sa.String(), nullable=False),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("temperature", sa.Float(), nullable=False),
        sa.Column("vibration", sa.Float(), nullable=False),
        sa.Column("pressure", sa.Float(), nullable=False),
        sa.Column("rpm", sa.Integer(), nullable=False),
        sa.Column("power_consumption", sa.Float(), nullable=False),
        sa.ForeignKeyConstraint(
            ["machine_id"], ["machines.machine_id"], ondelete="RESTRICT"
        ),
    )
    op.create_index("ix_machine_telemetry_machine_id", "machine_telemetry", ["machine_id"])
    op.create_index("ix_machine_telemetry_event_time", "machine_telemetry", ["event_time"])


def downgrade() -> None:
    raise RuntimeError("Destructive downgrade disabled to protect existing telemetry data.")
