import logging
from typing import Annotated
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Path, Query, status
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.repositories import machines as machine_repository
from app.repositories import telemetry as telemetry_repository
from app.repositories import plants as plant_repository
from app.schemas import (
    CollectionResponse,
    MachineCollectionResponse,
    MachineRead,
    PlantCollectionResponse,
    PlantCreate,
    PlantRead,
    TelemetryCollectionResponse,
)

router = APIRouter()
logger = logging.getLogger(__name__)


@router.get("/plants", response_model=PlantCollectionResponse, tags=["plants"])
async def list_plants(
    session: AsyncSession = Depends(get_session),
) -> PlantCollectionResponse:
    try:
        return PlantCollectionResponse(items=await plant_repository.list_plants(session))
    except SQLAlchemyError as exc:
        logger.warning("Plant list query failed: %s", type(exc).__name__)
        raise HTTPException(status_code=503, detail="Plant data is temporarily unavailable.") from exc


@router.post("/plants", response_model=PlantRead, status_code=status.HTTP_201_CREATED, tags=["plants"])
async def create_plant(
    plant: PlantCreate,
    session: AsyncSession = Depends(get_session),
) -> PlantRead:
    plant_id = plant.plant_id.strip()
    name = plant.name.strip()
    if not plant_id or not name:
        raise HTTPException(status_code=422, detail="Plant ID and name must not be blank.")
    try:
        return await plant_repository.create_plant(session, plant_id, name)
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(status_code=409, detail="A plant with this ID already exists.") from exc
    except SQLAlchemyError as exc:
        await session.rollback()
        logger.warning("Plant creation failed: %s", type(exc).__name__)
        raise HTTPException(status_code=503, detail="Plant data is temporarily unavailable.") from exc


def pipeline_unavailable(name: str) -> CollectionResponse:
    return CollectionResponse(
        items=[],
        available=False,
        message=f"{name} data source is not integrated yet; no production data is being simulated.",
    )


@router.get("/machines", response_model=MachineCollectionResponse, tags=["machines"])
async def list_machines(
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    plant_id: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
    session: AsyncSession = Depends(get_session),
) -> MachineCollectionResponse:
    try:
        items = await machine_repository.list_machines(session, limit, plant_id)
        return MachineCollectionResponse(items=items)
    except SQLAlchemyError as exc:
        logger.warning("Machine list query failed: %s", type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Machine data is temporarily unavailable.",
        ) from exc


@router.get("/machines/{machine_id}", response_model=MachineRead, tags=["machines"])
async def get_machine(
    machine_id: Annotated[str, Path(min_length=1, max_length=255)],
    session: AsyncSession = Depends(get_session),
):
    try:
        machine = await machine_repository.get_machine(session, machine_id)
    except SQLAlchemyError as exc:
        logger.warning("Machine detail query failed: %s", type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Machine data is temporarily unavailable.",
        ) from exc
    if machine is None:
        raise HTTPException(status_code=404, detail="Machine was not found.")
    return machine


@router.get("/metrics/live", response_model=TelemetryCollectionResponse, tags=["metrics"])
async def live_metrics(
    machine_id: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
    plant_id: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    session: AsyncSession = Depends(get_session),
) -> TelemetryCollectionResponse:
    if machine_id is not None and not machine_id.strip():
        raise HTTPException(status_code=422, detail="machine_id must not be blank.")
    if start_time and start_time.tzinfo is None:
        raise HTTPException(status_code=422, detail="start_time must include a timezone.")
    if end_time and end_time.tzinfo is None:
        raise HTTPException(status_code=422, detail="end_time must include a timezone.")
    if start_time and end_time and start_time > end_time:
        raise HTTPException(
            status_code=422,
            detail="start_time must be earlier than or equal to end_time.",
        )
    try:
        items = await telemetry_repository.list_live_metrics(
            session,
            machine_id=machine_id,
            plant_id=plant_id,
            start_time=start_time,
            end_time=end_time,
            limit=limit,
        )
        return TelemetryCollectionResponse(items=items)
    except SQLAlchemyError as exc:
        logger.warning("Live metrics query failed: %s", type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Live metrics are temporarily unavailable.",
        ) from exc


@router.get("/analytics/production", response_model=CollectionResponse, tags=["analytics"])
async def production_analytics() -> CollectionResponse:
    return pipeline_unavailable("Production analytics")


@router.get("/predictions", response_model=CollectionResponse, tags=["predictions"])
async def predictions() -> CollectionResponse:
    return pipeline_unavailable("Machine learning inference")


@router.get("/alerts", response_model=CollectionResponse, tags=["alerts"])
async def alerts() -> CollectionResponse:
    return pipeline_unavailable("Alert stream")
