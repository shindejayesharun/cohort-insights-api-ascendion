"""Integration tests for graceful degradation when Redis is unavailable."""

from __future__ import annotations

from unittest.mock import AsyncMock

from httpx import AsyncClient
from redis.exceptions import ConnectionError as RedisConnectionError


async def test_graceful_degradation_when_redis_is_unavailable(
    client: AsyncClient, app_instance
) -> None:
    broken_redis = AsyncMock()
    broken_redis.ping.side_effect = RedisConnectionError("Redis down")
    broken_redis.get.side_effect = RedisConnectionError("Redis down")
    broken_redis.set.side_effect = RedisConnectionError("Redis down")
    broken_redis.eval.side_effect = RedisConnectionError("Redis down")
    broken_redis.lpush.side_effect = RedisConnectionError("Redis down")
    app_instance.state.redis_client = broken_redis

    # /health stays 200 in degraded mode when MongoDB is up and Redis is down
    health = await client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "degraded"
    assert health.json()["dependencies"]["mongodb"]["status"] == "up"
    assert health.json()["dependencies"]["redis"]["status"] == "down"

    # Rate limiter gracefully falls back to MongoDB count_documents (3 allowed, 4th -> 429)
    for i in range(3):
        r = await client.post(
            "/documents",
            json={
                "user_id": "alice",
                "title": f"Fallback {i}",
                "content": f"Fallback content {i}",
            },
        )
        assert r.status_code == 201

    fourth = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Fallback 4",
            "content": "Fallback content 4",
        },
    )
    assert fourth.status_code == 429
