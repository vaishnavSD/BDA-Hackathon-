from sqlalchemy import ForeignKey, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class Machine(Base):
    """Machine identity, keyed by the documented machine_id field."""

    __tablename__ = "machines"

    machine_id: Mapped[str] = mapped_column(String, primary_key=True)
    plant_id: Mapped[str] = mapped_column(
        String, ForeignKey("plants.plant_id", ondelete="RESTRICT"), index=True, nullable=False
    )
    plant: Mapped["Plant"] = relationship(back_populates="machines")
    telemetry: Mapped[list["Telemetry"]] = relationship(
        back_populates="machine",
        passive_deletes=True,
    )
