"""Add plant ownership to machines and seed the initial local plant."""

from alembic import op
import sqlalchemy as sa

revision = "0002_plants"
down_revision = "0001_machine_telemetry"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "plants",
        sa.Column("plant_id", sa.String(), primary_key=True, nullable=False),
        sa.Column("name", sa.String(), nullable=False),
    )
    op.execute("INSERT INTO plants (plant_id, name) VALUES ('plant-01', 'Plant 01')")
    op.add_column("machines", sa.Column("plant_id", sa.String(), nullable=True))
    op.execute("UPDATE machines SET plant_id = 'plant-01' WHERE plant_id IS NULL")
    op.alter_column("machines", "plant_id", nullable=False)
    op.create_foreign_key(
        "fk_machines_plant_id_plants",
        "machines",
        "plants",
        ["plant_id"],
        ["plant_id"],
        ondelete="RESTRICT",
    )
    op.create_index("ix_machines_plant_id", "machines", ["plant_id"])


def downgrade() -> None:
    raise RuntimeError("Destructive downgrade disabled to protect plant and machine data.")
