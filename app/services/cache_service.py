"""Content-hash keyed Redis cache with graceful degradation."""

from __future__ import annotations

import json
import logging
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


class ContentCacheService:
    """Stores computed (summary, tags) strictly keyed by content SHA-256 hash."""

    def __init__(self, redis: Redis | None, *, ttl_seconds: int = 86400) -> None:
        self._redis = redis
        self._ttl_seconds = ttl_seconds

    @staticmethod
    def _key(content_hash: str) -> str:
        return f"cache:content:{content_hash}"

    async def get_cached_result(self, content_hash: str) -> dict[str, Any] | None:
        """Return cached summary & tags if present and hash-verified, else None."""
        if self._redis is None:
            return None
        try:
            raw = await self._redis.get(self._key(content_hash))
        except RedisError as exc:
            logger.warning(
                "Redis unavailable during cache lookup; treating as cache miss",
                extra={"content_hash": content_hash, "error": str(exc)},
            )
            return None

        if raw is None:
            return None

        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            logger.warning(
                "Corrupt cache entry ignored",
                extra={"content_hash": content_hash},
            )
            return None

        if (
            not isinstance(payload, dict)
            or payload.get("content_hash") != content_hash
            or not isinstance(payload.get("summary"), str)
            or not isinstance(payload.get("tags"), list)
        ):
            return None

        return payload

    async def set_cached_result(
        self,
        *,
        content_hash: str,
        summary: str,
        tags: list[str],
    ) -> None:
        """Persist computed result under content_hash with TTL."""
        if self._redis is None:
            return
        payload = json.dumps(
            {
                "content_hash": content_hash,
                "summary": summary,
                "tags": tags,
            }
        )
        try:
            await self._redis.set(self._key(content_hash), payload, ex=self._ttl_seconds)
        except RedisError as exc:
            logger.warning(
                "Redis unavailable during cache write; continuing without caching",
                extra={"content_hash": content_hash, "error": str(exc)},
            )
