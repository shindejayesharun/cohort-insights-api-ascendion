"""Concurrent async pipeline worker runner (standalone or embedded)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from uuid import uuid4

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.config import Settings, get_settings
from app.db.mongo import create_mongo_client, ensure_indexes
from app.db.redis import create_redis_client
from app.logging import configure_logging
from app.repositories.document_repo import DocumentRepository
from app.services.cache_service import ContentCacheService
from app.services.document_service import WORKER_WAKEUP_QUEUE_KEY
from app.services.pipeline_service import PipelineService
from app.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)


class WorkerPool:
    """Runs N concurrent asyncio worker loops claiming jobs safely via MongoDB CAS."""

    def __init__(
        self,
        *,
        repo: DocumentRepository,
        pipeline: PipelineService,
        redis: Redis | None,
        settings: Settings,
    ) -> None:
        self._repo = repo
        self._pipeline = pipeline
        self._redis = redis
        self._settings = settings
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        """Spawn configured number of worker coroutines."""
        for idx in range(self._settings.worker_concurrency):
            worker_id = f"worker-{idx}-{uuid4().hex[:8]}"
            task = asyncio.create_task(
                self._worker_loop(worker_id),
                name=f"pipeline-{worker_id}",
            )
            self._tasks.append(task)
        logger.info(
            "Started worker pool",
            extra={"concurrency": self._settings.worker_concurrency},
        )

    async def stop(self) -> None:
        """Signal worker loops to stop and await graceful completion."""
        self._stop_event.set()
        if not self._tasks:
            return
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("Stopped worker pool")

    async def _wait_for_signal_or_timeout(self) -> None:
        if self._redis is not None:
            try:
                await self._redis.brpop(
                    WORKER_WAKEUP_QUEUE_KEY,
                    timeout=max(1, int(self._settings.worker_poll_interval_seconds)),
                )
                return
            except RedisError as exc:
                logger.warning(
                    "Redis unavailable in worker wakeup; sleeping poll interval",
                    extra={"error": str(exc)},
                )
        await asyncio.sleep(self._settings.worker_poll_interval_seconds)

    async def _worker_loop(self, worker_id: str) -> None:
        while not self._stop_event.is_set():
            try:
                claimed = await self._repo.claim_next_stage(
                    worker_id=worker_id,
                    lease_seconds=self._settings.worker_lease_seconds,
                )
                if claimed is None:
                    await self._wait_for_signal_or_timeout()
                    continue

                doc, stage = claimed
                await self._pipeline.process_claimed_stage(doc, stage)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(
                    "Unexpected error in worker loop",
                    extra={"worker_id": worker_id, "error": str(exc)},
                )
                await asyncio.sleep(self._settings.worker_poll_interval_seconds)


async def run_standalone_worker() -> None:
    """Entrypoint for running the background worker container."""
    settings = get_settings()
    configure_logging(settings.log_level)

    mongo_client = create_mongo_client(settings.mongodb_uri)
    db = mongo_client[settings.mongodb_db_name]
    await ensure_indexes(db)

    redis_client = create_redis_client(
        settings.redis_url,
        socket_timeout=settings.redis_socket_timeout_seconds,
        connect_timeout=settings.redis_connect_timeout_seconds,
    )
    repo = DocumentRepository(db)
    cache = ContentCacheService(
        redis_client, ttl_seconds=settings.content_cache_ttl_seconds
    )
    rate_limiter = RateLimitService(
        redis_client,
        repo,
        max_active=settings.max_active_docs_per_user,
        key_ttl_seconds=settings.rate_limit_key_ttl_seconds,
    )
    pipeline = PipelineService(
        repo=repo,
        cache=cache,
        rate_limiter=rate_limiter,
        redis=redis_client,
        settings=settings,
    )

    pool = WorkerPool(
        repo=repo,
        pipeline=pipeline,
        redis=redis_client,
        settings=settings,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            # Windows event loops do not support add_signal_handler for SIGTERM.
            loop.add_signal_handler(sig, stop_event.set)

    pool.start()
    try:
        await stop_event.wait()
    finally:
        await pool.stop()
        await redis_client.aclose()
        await mongo_client.close()


if __name__ == "__main__":
    asyncio.run(run_standalone_worker())
