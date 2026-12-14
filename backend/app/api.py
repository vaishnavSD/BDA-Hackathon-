import json
import logging
from typing import Annotated
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Path, Query, status
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.db import get_session
from app.repositories import machines as machine_repository
from app.repositories import telemetry as telemetry_repository
from app.repositories import plants as plant_repository
from app.schemas import MachineCollectionResponse, MachineRead, PlantCollectionResponse, PlantCreate, PlantRead, TelemetryCollectionResponse

router=APIRouter()
logger=logging.getLogger(__name__)
settings=get_settings()

@router.get("/plants",response_model=PlantCollectionResponse,tags=["plants"])
async def list_plants(session:AsyncSession=Depends(get_session)):
    try: return PlantCollectionResponse(items=await plant_repository.list_plants(session))
    except SQLAlchemyError as exc:
        logger.warning("Plant list query failed: %s",type(exc).__name__)
        raise HTTPException(status_code=503,detail="Plant data is temporarily unavailable.") from exc

@router.post("/plants",response_model=PlantRead,status_code=status.HTTP_201_CREATED,tags=["plants"])
async def create_plant(plant:PlantCreate,session:AsyncSession=Depends(get_session)):
    plant_id,name=plant.plant_id.strip(),plant.name.strip()
    if not plant_id or not name: raise HTTPException(status_code=422,detail="Plant ID and name must not be blank.")
    try: return await plant_repository.create_plant(session,plant_id,name)
    except IntegrityError as exc:
        await session.rollback(); raise HTTPException(status_code=409,detail="A plant with this ID already exists.") from exc
    except SQLAlchemyError as exc:
        await session.rollback(); logger.warning("Plant creation failed: %s",type(exc).__name__)
        raise HTTPException(status_code=503,detail="Plant data is temporarily unavailable.") from exc

@router.get("/machines",response_model=MachineCollectionResponse,tags=["machines"])
async def list_machines(limit:Annotated[int,Query(ge=1,le=500)]=100,plant_id:Annotated[str|None,Query(min_length=1,max_length=255)]=None,session:AsyncSession=Depends(get_session)):
    try: return MachineCollectionResponse(items=await machine_repository.list_machines(session,limit,plant_id))
    except SQLAlchemyError as exc:
        logger.warning("Machine list query failed: %s",type(exc).__name__)
        raise HTTPException(status_code=503,detail="Machine data is temporarily unavailable.") from exc

@router.get("/machines/{machine_id}",response_model=MachineRead,tags=["machines"])
async def get_machine(machine_id:Annotated[str,Path(min_length=1,max_length=255)],session:AsyncSession=Depends(get_session)):
    try: machine=await machine_repository.get_machine(session,machine_id)
    except SQLAlchemyError as exc:
        logger.warning("Machine detail query failed: %s",type(exc).__name__)
        raise HTTPException(status_code=503,detail="Machine data is temporarily unavailable.") from exc
    if machine is None: raise HTTPException(status_code=404,detail="Machine was not found.")
    return machine

@router.get("/metrics/live",response_model=TelemetryCollectionResponse,tags=["metrics"])
async def live_metrics(machine_id:Annotated[str|None,Query(min_length=1,max_length=255)]=None,plant_id:Annotated[str|None,Query(min_length=1,max_length=255)]=None,start_time:datetime|None=None,end_time:datetime|None=None,limit:Annotated[int,Query(ge=1,le=1000)]=100,session:AsyncSession=Depends(get_session)):
    if (start_time and start_time.tzinfo is None) or (end_time and end_time.tzinfo is None):
        raise HTTPException(status_code=422,detail="Timestamps must include a timezone.")
    if start_time and end_time and start_time>end_time:
        raise HTTPException(status_code=422,detail="start_time must be earlier than or equal to end_time.")
    try:
        stored=await telemetry_repository.list_live_metrics(session,machine_id=machine_id,plant_id=plant_id,start_time=start_time,end_time=end_time,limit=limit)
        if stored: return TelemetryCollectionResponse(items=stored,message="Historical telemetry loaded from PostgreSQL.")
    except SQLAlchemyError as exc:
        logger.warning("PostgreSQL telemetry read failed; trying Redis: %s",type(exc).__name__)
    if not settings.redis_url: return TelemetryCollectionResponse(items=[],available=False,message="No telemetry in PostgreSQL and Redis is not configured.")
    client=Redis.from_url(settings.redis_url,decode_responses=True)
    try:
        keys=await client.keys("factorypulse:telemetry:latest:*")
        items=[]
        for key in keys:
            raw=await client.get(key)
            if not raw: continue
            event=json.loads(raw)
            if machine_id and event.get("machine_id")!=machine_id: continue
            if plant_id and event.get("plant_id")!=plant_id: continue
            stamp=event.get("event_time")
            if start_time and stamp and datetime.fromisoformat(stamp.replace("Z","+00:00"))<start_time: continue
            if end_time and stamp and datetime.fromisoformat(stamp.replace("Z","+00:00"))>end_time: continue
            items.append({"event_id":event.get("event_id",""),"machine_id":event.get("machine_id",""),"event_time":stamp,
                "temperature":event.get("temperature_c"),"vibration":event.get("vibration_mm_s"),
                "pressure":event.get("pressure_bar"),"rpm":event.get("rpm"),"power_consumption":None})
        items.sort(key=lambda item:item.get("event_time") or "",reverse=True)
        return TelemetryCollectionResponse(items=items[:limit],available=bool(items),message="Latest telemetry loaded from Redis live state.")
    except Exception as exc:
        logger.exception("Redis telemetry read failed")
        raise HTTPException(status_code=503,detail="Live telemetry is temporarily unavailable.") from exc
    finally: await client.aclose()

@router.get("/stream/latest",tags=["live"])
async def latest_live_state(plant_id:str|None=None,limit:int=Query(100,ge=1,le=500)):
    if not settings.redis_url: return {"items":[],"available":False,"message":"REDIS_URL is not configured."}
    client=Redis.from_url(settings.redis_url,decode_responses=True)
    try:
        keys=await client.keys("factorypulse:telemetry:latest:*"); items=[]
        for key in keys:
            raw=await client.get(key)
            if raw:
                item=json.loads(raw)
                if plant_id is None or item.get("plant_id")==plant_id: items.append(item)
        items.sort(key=lambda x:x.get("event_time",""),reverse=True)
        return {"items":items[:limit],"available":bool(items),"message":"Latest telemetry from Redis."}
    finally: await client.aclose()

@router.get("/analytics/production",tags=["analytics"])
async def production_analytics():
    if not settings.redis_url: return {"items":[],"available":False,"message":"Redis is not configured."}
    client=Redis.from_url(settings.redis_url,decode_responses=True)
    try:
        keys=await client.keys("factorypulse:production:counts:*"); items=[]
        for key in keys: items.append({"plant_id":key.rsplit(":",1)[-1],"events":await client.hgetall(key)})
        return {"items":items,"available":bool(items),"message":"Live production event counts."}
    finally: await client.aclose()

@router.get("/analytics/historical", tags=["analytics"])
async def historical_analytics(
    plant_id: Annotated[str | None, Query(min_length=1, max_length=255)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    session: AsyncSession = Depends(get_session),
):
    plant_filter = "WHERE plant_id = :plant_id" if plant_id is not None else ""
    telemetry_query = text(
        f"""
        SELECT 'telemetry' AS metric_type, plant_id, window_start,
               telemetry_events AS event_count, fault_events,
               avg_temperature_c, max_temperature_c, avg_vibration_mm_s,
               avg_health, CAST(NULL AS BIGINT) AS total_quantity,
               CAST(NULL AS BIGINT) AS rejected_quantity
        FROM factorypulse_telemetry_hourly
        {plant_filter}
        ORDER BY window_start DESC
        LIMIT :limit
        """
    )
    production_query = text(
        f"""
        SELECT 'production' AS metric_type, plant_id, window_start,
               event_count, CAST(NULL AS BIGINT) AS fault_events,
               CAST(NULL AS DOUBLE PRECISION) AS avg_temperature_c,
               CAST(NULL AS DOUBLE PRECISION) AS max_temperature_c,
               CAST(NULL AS DOUBLE PRECISION) AS avg_vibration_mm_s,
               CAST(NULL AS DOUBLE PRECISION) AS avg_health,
               total_quantity, rejected_quantity
        FROM factorypulse_production_hourly
        {plant_filter}
        ORDER BY window_start DESC
        LIMIT :limit
        """
    )
    try:
        parameters: dict[str, int | str] = {"limit": limit}
        if plant_id is not None:
            parameters["plant_id"] = plant_id
        telemetry = await session.execute(telemetry_query, parameters)
        production = await session.execute(production_query, parameters)
        items = [dict(row) for row in telemetry.mappings().all()]
        items.extend(dict(row) for row in production.mappings().all())
        items.sort(key=lambda item: item["window_start"], reverse=True)
        return {
            "items": items[:limit],
            "available": bool(items),
            "message": (
                "Hourly Silver/Gold metrics loaded from PostgreSQL."
                if items
                else "Historical analytics are waiting for an Airflow curation run."
            ),
        }
    except SQLAlchemyError as exc:
        await session.rollback()
        logger.warning("Historical analytics query failed: %s", type(exc).__name__)
        raise HTTPException(
            status_code=503,
            detail="Historical analytics are temporarily unavailable.",
        ) from exc

@router.get("/predictions",tags=["predictions"])
async def predictions():
    if not settings.redis_url: return {"items":[],"available":False,"message":"Redis is not configured."}
    client=Redis.from_url(settings.redis_url,decode_responses=True)
    try:
        values=await client.lrange("factorypulse:predictions",0,99)
        return {"items":[json.loads(v) for v in values],"available":bool(values),"message":"Latest model predictions."}
    finally: await client.aclose()

@router.get("/alerts",tags=["alerts"])
async def alerts(limit:int=Query(100,ge=1,le=500)):
    if not settings.redis_url: return {"items":[],"available":False,"message":"Redis is not configured."}
    client=Redis.from_url(settings.redis_url,decode_responses=True)
    try:
        values=await client.lrange("factorypulse:alerts",0,limit-1)
        return {"items":[json.loads(v) for v in values],"available":True,"message":"Latest machine alerts."}
    finally: await client.aclose()
