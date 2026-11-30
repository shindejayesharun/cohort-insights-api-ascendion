"""Environment-backed application configuration."""

from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed configuration loaded from environment variables or .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "cohort-insights-api"
    app_env: str = "development"
    log_level: str = "INFO"

    mongodb_uri: str = "mongodb://localhost:27017"
    mongodb_db_name: str = "cohort_insights"

    redis_url: str = "redis://localhost:6379/0"
    redis_socket_timeout_seconds: float = Field(default=1.5, gt=0.0)
    redis_connect_timeout_seconds: float = Field(default=1.5, gt=0.0)

    content_cache_ttl_seconds: int = Field(default=86400, ge=1)
    max_active_docs_per_user: int = Field(default=3, ge=1)
    rate_limit_key_ttl_seconds: int = Field(default=3600, ge=60)

    stage_1_min_seconds: float = Field(default=10.0, ge=0.0)
    stage_1_max_seconds: float = Field(default=20.0, ge=0.0)
    stage_2_min_seconds: float = Field(default=5.0, ge=0.0)
    stage_2_max_seconds: float = Field(default=15.0, ge=0.0)
    stage_failure_rate: float = Field(default=0.10, ge=0.0, le=1.0)
    max_stage_retries: int = Field(default=2, ge=0, le=10)
    retry_base_delay_seconds: float = Field(default=0.5, ge=0.0)

    embedded_worker: bool = False
    worker_concurrency: int = Field(default=4, ge=1, le=64)
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0.05)
    worker_lease_seconds: float = Field(default=60.0, ge=5.0)

    @model_validator(mode="after")
    def _validate_stage_ranges(self) -> "Settings":
        if self.stage_1_max_seconds < self.stage_1_min_seconds:
            raise ValueError("stage_1_max_seconds must be >= stage_1_min_seconds")
        if self.stage_2_max_seconds < self.stage_2_min_seconds:
            raise ValueError("stage_2_max_seconds must be >= stage_2_min_seconds")
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance."""
    return Settings()
