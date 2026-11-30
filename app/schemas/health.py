"""Health-check endpoint schemas."""

from __future__ import annotations

from pydantic import BaseModel


class DependencyHealth(BaseModel):
    """Status and latency of a backing dependency."""

    status: str
    latency_ms: float | None = None
    detail: str | None = None


class HealthCheckResponse(BaseModel):
    """Response schema for GET /health."""

    status: str
    dependencies: dict[str, DependencyHealth]
