"""Per-user active-job rate limiting backed by Redis SETs with MongoDB fallback."""

from __future__ import annotations

import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.db.redis import ACQUIRE_ACTIVE_SLOT_LUA, RELEASE_ACTIVE_SLOT_LUA
from app.repositories.document_repo import DocumentRepository

logger = logging.getLogger(__name__)


class RateLimitExceededError(Exception):
    """Raised when a user exceeds the concurrent active pipeline document limit."""

    def __init__(self, user_id: str, limit: int) -> None:
        self.user_id = user_id
        self.limit = limit
        super().__init__(
            f"User '{user_id}' has reached the limit of {limit} concurrent active documents"
        )


class RateLimitService:
    """Tracks concurrent documents in {queued, processing, enriching} per user."""

    def __init__(
        self,
        redis: Redis | None,
        repo: DocumentRepository,
        *,
        max_active: int = 3,
        key_ttl_seconds: int = 3600,
    ) -> None:
        self._redis = redis
        self._repo = repo
        self._max_active = max_active
        self._key_ttl = key_ttl_seconds

    @staticmethod
    def _key(user_id: str) -> str:
        return f"ratelimit:active:{user_id}"

    async def acquire_slot(self, user_id: str, document_id: str) -> None:
        """Reserve an active pipeline slot for (user_id, document_id) or raise 429."""
        if self._redis is not None:
            try:
                allowed = await self._redis.eval(
                    ACQUIRE_ACTIVE_SLOT_LUA,
                    1,
                    self._key(user_id),
                    document_id,
                    str(self._max_active),
                    str(self._key_ttl),
                )
                if int(allowed) == 1:
                    return
                raise RateLimitExceededError(user_id=user_id, limit=self._max_active)
            except RedisError as exc:
                logger.warning(
                    "Redis unavailable during rate-limit acquire; falling back to MongoDB",
                    extra={"user_id": user_id, "error": str(exc)},
                )

        # Graceful degradation: count active docs directly in MongoDB via indexed query.
        existing = await self._repo.get_by_id_for_user(document_id, user_id)
        if existing is not None and existing.get("status") in {
            "queued",
            "processing",
            "enriching",
        }:
            return

        active_count = await self._repo.count_active_for_user(user_id)
        if active_count >= self._max_active:
            raise RateLimitExceededError(user_id=user_id, limit=self._max_active)

    async def release_slot(self, user_id: str, document_id: str) -> None:
        """Release an active pipeline slot upon completion or failure."""
        if self._redis is None:
            return
        try:
            await self._redis.eval(
                RELEASE_ACTIVE_SLOT_LUA,
                1,
                self._key(user_id),
                document_id,
            )
        except RedisError as exc:
            logger.warning(
                "Redis unavailable during rate-limit release; TTL will expire key",
                extra={"user_id": user_id, "document_id": document_id, "error": str(exc)},
            )
