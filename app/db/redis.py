"""Redis async client management, Lua rate-limit scripts, and health check."""

from __future__ import annotations

import logging
import time

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

# Atomic active-slot acquisition using a Redis SET per user.
# Using a SET keyed by document_id prevents double-counting when a user
# PATCHes an already-active document and eliminates counter drift.
ACQUIRE_ACTIVE_SLOT_LUA = """
local key = KEYS[1]
local doc_id = ARGV[1]
local max_active = tonumber(ARGV[2])
local ttl_seconds = tonumber(ARGV[3])

if redis.call("SISMEMBER", key, doc_id) == 1 then
    redis.call("EXPIRE", key, ttl_seconds)
    return 1
end

local current = redis.call("SCARD", key)
if current >= max_active then
    return 0
end

redis.call("SADD", key, doc_id)
redis.call("EXPIRE", key, ttl_seconds)
return 1
"""

RELEASE_ACTIVE_SLOT_LUA = """
local key = KEYS[1]
local doc_id = ARGV[1]
redis.call("SREM", key, doc_id)
return redis.call("SCARD", key)
"""


def create_redis_client(
    url: str,
    socket_timeout: float = 1.5,
    connect_timeout: float = 1.5,
) -> Redis:
    """Create an async Redis client with bounded timeouts."""
    return Redis.from_url(
        url,
        decode_responses=True,
        socket_timeout=socket_timeout,
        socket_connect_timeout=connect_timeout,
    )


async def ping_redis(client: Redis) -> tuple[bool, float | None, str | None]:
    """Check Redis connectivity and return (ok, latency_ms, error_detail)."""
    start = time.perf_counter()
    try:
        pong = await client.ping()
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
        return bool(pong), latency_ms, None
    except RedisError as exc:
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
        logger.warning("Redis health ping failed", extra={"error": str(exc)})
        return False, latency_ms, str(exc)
