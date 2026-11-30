"""Shared fixtures for integration tests."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.db.mongo import DOCUMENTS_COLLECTION, create_mongo_client, ensure_indexes
from app.db.redis import create_redis_client
from app.main import create_app
from app.repositories.document_repo import DocumentRepository
from app.services.cache_service import ContentCacheService
from app.services.pipeline_service import PipelineService
from app.services.rate_limit_service import RateLimitService


@pytest.fixture
def test_settings() -> Settings:
    """Fast deterministic settings for integration tests."""
    return Settings(
        app_env="test",
        log_level="WARNING",
        mongodb_uri=os.getenv("TEST_MONGODB_URI", "mongodb://localhost:27017"),
        mongodb_db_name=os.getenv("TEST_MONGODB_DB_NAME", "cohort_insights_test"),
        redis_url=os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15"),
        stage_1_min_seconds=0.01,
        stage_1_max_seconds=0.02,
        stage_2_min_seconds=0.01,
        stage_2_max_seconds=0.02,
        stage_failure_rate=0.0,
        max_stage_retries=2,
        retry_base_delay_seconds=0.01,
        embedded_worker=False,
        worker_concurrency=2,
        worker_poll_interval_seconds=0.1,
        worker_lease_seconds=10.0,
    )


@pytest_asyncio.fixture
async def app_instance(test_settings: Settings):  # type: ignore[no-untyped-def]
    """Create FastAPI app with clean MongoDB test database and Redis DB."""
    mongo_client = create_mongo_client(test_settings.mongodb_uri)
    redis_client = create_redis_client(test_settings.redis_url)

    try:
        await mongo_client.admin.command("ping")
        await redis_client.ping()
    except Exception as exc:
        await redis_client.aclose()
        await mongo_client.close()
        pytest.skip(f"MongoDB or Redis unavailable for integration tests: {exc}")

    db = mongo_client[test_settings.mongodb_db_name]
    await db[DOCUMENTS_COLLECTION].drop()
    await redis_client.flushdb()
    await ensure_indexes(db)

    app = create_app(test_settings)
    app.state.settings = test_settings
    app.state.mongo_client = mongo_client
    app.state.mongo_db = db
    app.state.redis_client = redis_client

    yield app

    await db[DOCUMENTS_COLLECTION].drop()
    await redis_client.flushdb()
    await redis_client.aclose()
    await mongo_client.close()


@pytest_asyncio.fixture
async def client(app_instance) -> AsyncIterator[AsyncClient]:  # type: ignore[no-untyped-def]
    """Async httpx client bound directly to the ASGI app."""
    transport = ASGITransport(app=app_instance)
    async with AsyncClient(transport=transport, base_url="http://testserver") as ac:
        yield ac


@pytest.fixture
def pipeline_factory(app_instance, test_settings: Settings):  # type: ignore[no-untyped-def]
    """Factory to build PipelineService instances with custom RNG/settings for tests."""

    def _make(
        *,
        failure_rate: float = 0.0,
        max_retries: int = 2,
        stage_1_delay: float = 0.01,
        stage_2_delay: float = 0.01,
        rng=None,
    ) -> tuple[DocumentRepository, PipelineService]:
        cfg = test_settings.model_copy(
            update={
                "stage_failure_rate": failure_rate,
                "max_stage_retries": max_retries,
                "stage_1_min_seconds": stage_1_delay,
                "stage_1_max_seconds": stage_1_delay,
                "stage_2_min_seconds": stage_2_delay,
                "stage_2_max_seconds": stage_2_delay,
            }
        )
        repo = DocumentRepository(app_instance.state.mongo_db)
        redis_client = app_instance.state.redis_client
        cache = ContentCacheService(redis_client, ttl_seconds=cfg.content_cache_ttl_seconds)
        rate_limiter = RateLimitService(
            redis_client,
            repo,
            max_active=cfg.max_active_docs_per_user,
            key_ttl_seconds=cfg.rate_limit_key_ttl_seconds,
        )
        pipeline = PipelineService(
            repo=repo,
            cache=cache,
            rate_limiter=rate_limiter,
            redis=redis_client,
            settings=cfg,
            rng=rng,
        )
        return repo, pipeline

    return _make
