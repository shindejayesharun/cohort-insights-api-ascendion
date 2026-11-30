"""Health check route verifying MongoDB and Redis connectivity."""

from __future__ import annotations

from fastapi import APIRouter, Request, Response, status

from app.db.mongo import ping_mongo
from app.db.redis import ping_redis
from app.schemas.health import DependencyHealth, HealthCheckResponse

router = APIRouter(tags=["health"])


@router.get(
    "/health",
    response_model=HealthCheckResponse,
    responses={
        200: {"description": "Service is healthy or degraded (Redis fallback active)"},
        503: {"description": "Primary MongoDB dependency is unavailable"},
    },
)
async def health_check(request: Request, response: Response) -> HealthCheckResponse:
    """Verify MongoDB and Redis connectivity and report latency."""
    mongo_client = request.app.state.mongo_client
    redis_client = request.app.state.redis_client

    mongo_ok, mongo_ms, mongo_err = await ping_mongo(mongo_client)
    if redis_client is not None:
        redis_ok, redis_ms, redis_err = await ping_redis(redis_client)
    else:
        redis_ok, redis_ms, redis_err = False, None, "Redis client not configured"

    dependencies = {
        "mongodb": DependencyHealth(
            status="up" if mongo_ok else "down",
            latency_ms=mongo_ms,
            detail=mongo_err,
        ),
        "redis": DependencyHealth(
            status="up" if redis_ok else "down",
            latency_ms=redis_ms,
            detail=redis_err,
        ),
    }

    if not mongo_ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        overall = "unhealthy"
    elif not redis_ok:
        response.status_code = status.HTTP_200_OK
        overall = "degraded"
    else:
        response.status_code = status.HTTP_200_OK
        overall = "ok"

    return HealthCheckResponse(status=overall, dependencies=dependencies)
