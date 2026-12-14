from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "FactoryPulse API"
    api_prefix: str = "/api/v1"
    cors_origins: str = "http://localhost:5173"
    database_url: str | None = None
    redis_url: str | None = None
    hack_beacon_api_key: str | None = None
    hack_beacon_key: str | None = None
    hack_beacon_hack: int = 1
    hack_beacon_team: int = 12
    hack_beacon_interval_seconds: float = Field(default=10, gt=0)
    kafka_topic_partitions: int = Field(default=3, ge=1)

    model_config = SettingsConfigDict(
        env_file=Path(__file__).resolve().parents[2] / ".env",
        extra="ignore",
    )

    @property
    def allowed_origins(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def hack_beacon_enabled(self) -> bool:
        return bool(self.hack_beacon_api_key and self.hack_beacon_key)


@lru_cache
def get_settings() -> Settings:
    return Settings()
