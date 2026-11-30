"""FastAPI dependency injection helpers for identity, DB, and services."""

from __future__ import annotations

from fastapi import Depends, Header, HTTPException, Request, status
from pymongo.asynchronous.database import AsyncDatabase
from redis.asyncio import Redis

from app.config import Settings, get_settings
from app.logging import user_id_var
from app.repositories.document_repo import DocumentRepository
from app.schemas.common import validate_safe_identifier
from app.services.cache_service import ContentCacheService
from app.services.document_service import DocumentService
from app.services.rate_limit_service import RateLimitService


def get_mongo_db(request: Request) -> AsyncDatabase:
    """Return application AsyncDatabase from app state."""
    return request.app.state.mongo_db


def get_redis(request: Request) -> Redis | None:
    """Return async Redis client from app state."""
    return request.app.state.redis_client


def get_document_repo(db: AsyncDatabase = Depends(get_mongo_db)) -> DocumentRepository:
    """Provide DocumentRepository instance."""
    return DocumentRepository(db)


def get_rate_limiter(
    redis: Redis | None = Depends(get_redis),
    repo: DocumentRepository = Depends(get_document_repo),
    settings: Settings = Depends(get_settings),
) -> RateLimitService:
    """Provide RateLimitService instance."""
    return RateLimitService(
        redis=redis,
        repo=repo,
        max_active=settings.max_active_docs_per_user,
        key_ttl_seconds=settings.rate_limit_key_ttl_seconds,
    )


def get_cache_service(
    redis: Redis | None = Depends(get_redis),
    settings: Settings = Depends(get_settings),
) -> ContentCacheService:
    """Provide ContentCacheService instance."""
    return ContentCacheService(
        redis=redis,
        ttl_seconds=settings.content_cache_ttl_seconds,
    )


def get_document_service(
    repo: DocumentRepository = Depends(get_document_repo),
    rate_limiter: RateLimitService = Depends(get_rate_limiter),
    cache: ContentCacheService = Depends(get_cache_service),
    redis: Redis | None = Depends(get_redis),
) -> DocumentService:
    """Provide DocumentService instance."""
    return DocumentService(
        repo=repo,
        rate_limiter=rate_limiter,
        cache=cache,
        redis=redis,
    )


def get_required_caller_user_id(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str:
    """Extract and validate required X-User-Id header for ownership-scoped endpoints."""
    if x_user_id is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "error_code": "MISSING_CALLER_IDENTITY",
                "message": "X-User-Id header is required",
            },
        )
    try:
        validated = validate_safe_identifier(x_user_id, "X-User-Id")
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"error_code": "INVALID_CALLER_IDENTITY", "message": str(exc)},
        ) from exc

    user_id_var.set(validated)
    return validated


def get_optional_caller_user_id(
    x_user_id: str | None = Header(default=None, alias="X-User-Id"),
) -> str | None:
    """Extract and validate optional X-User-Id header on document submission."""
    if x_user_id is None:
        return None
    try:
        validated = validate_safe_identifier(x_user_id, "X-User-Id")
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"error_code": "INVALID_CALLER_IDENTITY", "message": str(exc)},
        ) from exc
    user_id_var.set(validated)
    return validated
