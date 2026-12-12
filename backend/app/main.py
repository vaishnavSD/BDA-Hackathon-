from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from app.api import router
from app.config import get_settings
from app.db import engine
from app.schemas import ComponentStatus, HealthResponse
from app.services.health import check_postgres, check_redis

settings = get_settings()


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield
    if engine is not None:
        await engine.dispose()


app = FastAPI(
    title=settings.app_name,
    description="FactoryPulse API. Pipeline-backed endpoints become available as integrations are connected.",
    version="0.1.0",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["*"],
)
app.include_router(router, prefix=settings.api_prefix)


@app.get("/health", response_model=HealthResponse, tags=["health"])
async def health() -> HealthResponse:
    postgres, postgres_detail = await check_postgres(settings)
    redis, redis_detail = await check_redis(settings)
    all_configured_available = all(
        status in {"available", "unconfigured"} for status in (postgres, redis)
    )
    return HealthResponse(
        status="ok" if all_configured_available else "degraded",
        components={
            "api": ComponentStatus(status="available"),
            "postgres": ComponentStatus(status=postgres, detail=postgres_detail),
            "redis": ComponentStatus(status=redis, detail=redis_detail),
            "pipeline": ComponentStatus(
                status="not_integrated",
                detail="Kafka, Spark and ML outputs are not connected to the API yet.",
            ),
        },
    )


@app.websocket("/ws/live")
async def live_updates(websocket: WebSocket) -> None:
    await websocket.accept()
    await websocket.send_json(
        {"type": "status", "state": "waiting_for_pipeline", "message": "Live data source is not integrated yet."}
    )
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        return
