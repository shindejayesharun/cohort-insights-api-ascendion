"""Integration tests for GET /health endpoint."""

from __future__ import annotations

from unittest.mock import AsyncMock

from httpx import AsyncClient
from pymongo.errors import ConnectionFailure


async def test_health_endpoint_ok_and_mongo_down_503(
    client: AsyncClient, app_instance
) -> None:
    ok_resp = await client.get("/health")
    assert ok_resp.status_code == 200
    body = ok_resp.json()
    assert body["status"] == "ok"
    assert body["dependencies"]["mongodb"]["status"] == "up"
    assert body["dependencies"]["redis"]["status"] == "up"

    broken_mongo = AsyncMock()
    broken_mongo.admin.command.side_effect = ConnectionFailure("MongoDB unreachable")
    app_instance.state.mongo_client = broken_mongo

    down_resp = await client.get("/health")
    assert down_resp.status_code == 503
    assert down_resp.json()["status"] == "unhealthy"
    assert down_resp.json()["dependencies"]["mongodb"]["status"] == "down"
