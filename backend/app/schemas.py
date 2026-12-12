from datetime import datetime

from pydantic import BaseModel, ConfigDict


class ComponentStatus(BaseModel):
    status: str
    detail: str | None = None


class HealthResponse(BaseModel):
    status: str
    components: dict[str, ComponentStatus]


class CollectionResponse(BaseModel):
    items: list[dict]
    available: bool
    message: str


class MachineRead(BaseModel):
    machine_id: str
    plant_id: str

    model_config = ConfigDict(from_attributes=True)


class TelemetryRead(BaseModel):
    event_id: str
    machine_id: str
    event_time: datetime
    temperature: float
    vibration: float
    pressure: float
    rpm: int
    power_consumption: float

    model_config = ConfigDict(from_attributes=True)


class MachineCollectionResponse(BaseModel):
    items: list[MachineRead]
    available: bool = True
    message: str = "Machine records loaded from PostgreSQL."


class PlantRead(BaseModel):
    plant_id: str
    name: str

    model_config = ConfigDict(from_attributes=True)


class PlantCreate(BaseModel):
    plant_id: str
    name: str


class PlantCollectionResponse(BaseModel):
    items: list[PlantRead]


class TelemetryCollectionResponse(BaseModel):
    items: list[TelemetryRead]
    available: bool = True
    message: str = "Telemetry records loaded from PostgreSQL."


