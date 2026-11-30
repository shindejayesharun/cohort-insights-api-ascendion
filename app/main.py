"""FastAPI application entrypoint, lifespan management, and exception handlers."""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.api.routes import documents, health
from app.config import Settings, get_settings
from app.db.mongo import create_mongo_client, ensure_indexes
from app.db.redis import create_redis_client
from app.logging import configure_logging, request_id_var, user_id_var
from app.repositories.document_repo import DocumentRepository, VersionConflictError
from app.services.cache_service import ContentCacheService
from app.services.document_service import ClientRefConflictError, DocumentNotFoundError
from app.services.pipeline_service import PipelineService
from app.services.rate_limit_service import RateLimitExceededError, RateLimitService
from app.worker.runner import WorkerPool

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure a FastAPI application instance."""
    cfg = settings or get_settings()
    configure_logging(cfg.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        mongo_client = create_mongo_client(cfg.mongodb_uri)
        mongo_db = mongo_client[cfg.mongodb_db_name]
        await ensure_indexes(mongo_db)

        redis_client = create_redis_client(
            cfg.redis_url,
            socket_timeout=cfg.redis_socket_timeout_seconds,
            connect_timeout=cfg.redis_connect_timeout_seconds,
        )

        app.state.settings = cfg
        app.state.mongo_client = mongo_client
        app.state.mongo_db = mongo_db
        app.state.redis_client = redis_client

        worker_pool: WorkerPool | None = None
        if cfg.embedded_worker:
            repo = DocumentRepository(mongo_db)
            cache = ContentCacheService(
                redis_client, ttl_seconds=cfg.content_cache_ttl_seconds
            )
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
            )
            worker_pool = WorkerPool(
                repo=repo,
                pipeline=pipeline,
                redis=redis_client,
                settings=cfg,
            )
            worker_pool.start()

        logger.info("Application startup complete", extra={"app_env": cfg.app_env})
        try:
            yield
        finally:
            if worker_pool is not None:
                await worker_pool.stop()
            await redis_client.aclose()
            await mongo_client.close()
            logger.info("Application shutdown complete")

    app = FastAPI(
        title="Cohort Insights API",
        version="0.1.0",
        description=(
            "Backend service ingesting documents through a two-stage async pipeline "
            "with strong staleness guarantees, partner crosswalk indexing, Redis "
            "rate limiting, and content-hash caching."
        ),
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def request_context_middleware(request: Request, call_next):  # type: ignore[no-untyped-def]
        req_id = request.headers.get("X-Request-Id") or str(uuid4())
        token_req = request_id_var.set(req_id)
        token_user = user_id_var.set(None)
        start = time.perf_counter()
        try:
            response = await call_next(request)
            duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
            response.headers["X-Request-Id"] = req_id
            logger.info(
                "HTTP request completed",
                extra={
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": response.status_code,
                    "duration_ms": duration_ms,
                },
            )
            return response
        finally:
            request_id_var.reset(token_req)
            user_id_var.reset(token_user)

    @app.exception_handler(DocumentNotFoundError)
    async def handle_not_found(_: Request, exc: DocumentNotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error_code": "DOCUMENT_NOT_FOUND", "message": str(exc)},
        )

    @app.exception_handler(ClientRefConflictError)
    async def handle_ref_conflict(_: Request, exc: ClientRefConflictError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"error_code": "CLIENT_DOC_REF_CONFLICT", "message": str(exc)},
        )

    @app.exception_handler(VersionConflictError)
    async def handle_version_conflict(
        _: Request, exc: VersionConflictError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={
                "error_code": "VERSION_CONFLICT",
                "message": str(exc),
                "details": {"current_version": exc.current_version},
            },
        )

    @app.exception_handler(RateLimitExceededError)
    async def handle_rate_limit(_: Request, exc: RateLimitExceededError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            headers={"Retry-After": "10"},
            content={
                "error_code": "RATE_LIMIT_EXCEEDED",
                "message": str(exc),
                "details": {"max_active_documents": exc.limit},
            },
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        _: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={
                "error_code": "VALIDATION_ERROR",
                "message": "Request validation failed",
                "details": {"errors": exc.errors()},
            },
        )

    @app.exception_handler(HTTPException)
    async def handle_http_exception(_: Request, exc: HTTPException) -> JSONResponse:
        if isinstance(exc.detail, dict):
            content = exc.detail
        else:
            content = {"error_code": "HTTP_ERROR", "message": str(exc.detail)}
        return JSONResponse(
            status_code=exc.status_code,
            headers=exc.headers,
            content=content,
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_exception(
        request: Request, exc: Exception
    ) -> JSONResponse:
        logger.exception(
            "Unhandled server error",
            extra={"path": request.url.path, "error": str(exc)},
        )
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "error_code": "INTERNAL_SERVER_ERROR",
                "message": "An unexpected internal error occurred",
            },
        )

    app.include_router(health.router)
    app.include_router(documents.router)
    return app


app = create_app()
