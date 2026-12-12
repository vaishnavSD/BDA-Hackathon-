from datetime import datetime

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class Telemetry(Base):
    """A telemetry event using only fields in the documented example contract."""

    __tablename__ = "machine_telemetry"

    event_id: Mapped[str] = mapped_column(String, primary_key=True)
    machine_id: Mapped[str] = mapped_column(
        String,
        ForeignKey("machines.machine_id", ondelete="RESTRICT"),
        index=True,
        nullable=False,
    )
    event_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    temperature: Mapped[float] = mapped_column(Float)
    vibration: Mapped[float] = mapped_column(Float)
    pressure: Mapped[float] = mapped_column(Float)
    rpm: Mapped[int] = mapped_column(Integer)
    power_consumption: Mapped[float] = mapped_column(Float)
    machine: Mapped["Machine"] = relationship(back_populates="telemetry")
