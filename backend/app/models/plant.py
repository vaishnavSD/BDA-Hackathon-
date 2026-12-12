from sqlalchemy import String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class Plant(Base):
    """Factory site that owns its machine registry."""

    __tablename__ = "plants"

    plant_id: Mapped[str] = mapped_column(String, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    machines: Mapped[list["Machine"]] = relationship(back_populates="plant")
