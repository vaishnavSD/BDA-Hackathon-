import asyncio
import json
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.api import router
from app.config import get_settings
from app.db import engine
from app.schemas import ComponentStatus, HealthResponse
from app.services.hack_beacon import run_hack_beacon
from app.services.health import check_postgres, check_redis

settings = get_settings()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI):
    beacon_task = None
    if settings.redis_url:
        client = Redis.from_url(settings.redis_url, decode_responses=True)
        try:
            await client.set("factorypulse:metrics:ws_clients", 0)
        except RedisError:
            logger.exception("Unable to initialize live WebSocket metric")
        finally:
            await client.aclose()
    if settings.hack_beacon_enabled:
        beacon_task = asyncio.create_task(run_hack_beacon(settings), name="hack-beacon")
    try:
        yield
    finally:
        if beacon_task is not None:
            beacon_task.cancel()
            try:
                await beacon_task
            except asyncio.CancelledError:
                pass
        if engine is not None:
            await engine.dispose()


app = FastAPI(title=settings.app_name, description="FactoryPulse live operations API", version="0.2.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=settings.allowed_origins, allow_credentials=True,
                   allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"], allow_headers=["*"])
app.include_router(router, prefix=settings.api_prefix)


@app.get("/health", response_model=HealthResponse, tags=["health"])
async def health() -> HealthResponse:
    postgres, postgres_detail = await check_postgres(settings)
    redis, redis_detail = await check_redis(settings)
    available = all(s in {"available", "unconfigured"} for s in (postgres, redis))
    return HealthResponse(status="ok" if available else "degraded", components={
        "api": ComponentStatus(status="available"),
        "postgres": ComponentStatus(status=postgres, detail=postgres_detail),
        "redis": ComponentStatus(status=redis, detail=redis_detail),
        "pipeline": ComponentStatus(status="available" if redis == "available" else "waiting",
                                    detail="Live events arrive through the Redis factorypulse:live channel." if redis == "available" else "Waiting for Redis stream sink.")
    })


@app.websocket("/ws/live")
async def live_updates(websocket: WebSocket) -> None:
    await websocket.accept()
    if not settings.redis_url:
        await websocket.send_json({"type":"status","state":"waiting","message":"REDIS_URL is not configured."})
        await websocket.close(code=1011)
        return
    client = Redis.from_url(settings.redis_url, decode_responses=True)
    pubsub = client.pubsub()
    registered = False
    try:
        await client.incr("factorypulse:metrics:ws_clients")
        registered = True
        await pubsub.subscribe("factorypulse:live")
        await websocket.send_json({"type":"status","state":"connected","message":"Subscribed to live factory events."})
        async for message in pubsub.listen():
            if message.get("type") != "message":
                continue
            try:
                await websocket.send_text(message["data"])
            except WebSocketDisconnect:
                break
    except WebSocketDisconnect:
        pass
    except Exception:
        logger.exception("WebSocket Redis subscription failed")
    finally:
        if registered:
            try:
                await client.decr("factorypulse:metrics:ws_clients")
            except RedisError:
                logger.exception("Unable to decrement live WebSocket metric")
        await pubsub.aclose()
        await client.aclose()
