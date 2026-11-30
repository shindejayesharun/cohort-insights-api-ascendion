"""Document submission, PATCH, lookup, listing, and worker notification service."""

from __future__ import annotations

import logging
import math
from typing import Any

from bson import ObjectId
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.domain.enums import ACTIVE_PIPELINE_STATUSES, DocumentStatus
from app.domain.hashing import compute_content_hash
from app.repositories.document_repo import (
    DocumentRepository,
    DuplicateClientRefError,
)
from app.schemas.common import PaginationMeta
from app.schemas.document import (
    DocumentCreateRequest,
    DocumentListResponse,
    DocumentPatchRequest,
    DocumentResponse,
    DocumentSubmitResponse,
)
from app.services.cache_service import ContentCacheService
from app.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)

WORKER_WAKEUP_QUEUE_KEY = "queue:pipeline:wakeup"


class DocumentNotFoundError(Exception):
    """Raised when a document does not exist or does not belong to the caller."""


class ClientRefConflictError(Exception):
    """Raised when a client_doc_ref collides with different content or another user."""


class DocumentService:
    """Orchestrates document API operations across MongoDB and Redis."""

    def __init__(
        self,
        repo: DocumentRepository,
        rate_limiter: RateLimitService,
        cache: ContentCacheService,
        redis: Redis | None,
    ) -> None:
        self._repo = repo
        self._rate_limiter = rate_limiter
        self._cache = cache
        self._redis = redis

    async def notify_worker(self, document_id: str) -> None:
        """Push a lightweight wakeup signal to Redis; workers also poll MongoDB."""
        if self._redis is None:
            return
        try:
            await self._redis.lpush(WORKER_WAKEUP_QUEUE_KEY, document_id)
        except RedisError as exc:
            logger.warning(
                "Redis unavailable for worker wakeup; MongoDB polling will pick up job",
                extra={"document_id": document_id, "error": str(exc)},
            )

    async def submit_document(
        self, payload: DocumentCreateRequest
    ) -> tuple[DocumentSubmitResponse, int]:
        """Submit a new document, enforcing crosswalk, cache, and per-user rate limit."""
        content_hash = compute_content_hash(payload.content)

        # 1. Crosswalk check before allocating any rate-limit slot.
        if payload.client_doc_ref is not None:
            existing = await self._repo.get_by_ref_internal(payload.client_doc_ref)
            if existing is not None:
                return self._resolve_existing_ref(
                    existing=existing,
                    caller_user_id=payload.user_id,
                    content_hash=content_hash,
                )

        # 2. Content-hash cache lookup (cache hits complete immediately without active slot).
        cached = await self._cache.get_cached_result(content_hash)

        # 3. Pre-generate ID so Redis SET rate-limit key is idempotent per document.
        pending_id = str(ObjectId())
        slot_acquired = False
        if cached is None:
            await self._rate_limiter.acquire_slot(payload.user_id, pending_id)
            slot_acquired = True

        try:
            doc = await self._repo.insert_new_document(
                doc_id=ObjectId(pending_id),
                user_id=payload.user_id,
                title=payload.title,
                content=payload.content,
                content_hash=content_hash,
                client_doc_ref=payload.client_doc_ref,
                cached_result=cached,
            )
        except DuplicateClientRefError as dup_exc:
            if slot_acquired:
                await self._rate_limiter.release_slot(payload.user_id, pending_id)
            existing = await self._repo.get_by_ref_internal(payload.client_doc_ref or "")
            if existing is not None:
                return self._resolve_existing_ref(
                    existing=existing,
                    caller_user_id=payload.user_id,
                    content_hash=content_hash,
                )
            raise ClientRefConflictError(
                "client_doc_ref is already registered with conflicting state"
            ) from dup_exc
        except Exception:
            if slot_acquired:
                await self._rate_limiter.release_slot(payload.user_id, pending_id)
            raise

        if cached is None:
            await self.notify_worker(str(doc["_id"]))

        return (
            DocumentSubmitResponse(
                document_id=str(doc["_id"]),
                user_id=doc["user_id"],
                status=DocumentStatus(doc["status"]),
                content_version=int(doc["content_version"]),
                content_hash=doc["content_hash"],
                client_doc_ref=doc.get("client_doc_ref"),
                cache_hit=bool(doc.get("cache_hit", False)),
                idempotent_replay=False,
            ),
            201,
        )

    def _resolve_existing_ref(
        self,
        *,
        existing: dict[str, Any],
        caller_user_id: str,
        content_hash: str,
    ) -> tuple[DocumentSubmitResponse, int]:
        if existing["user_id"] != caller_user_id:
            # Never disclose another user's document_id or content.
            raise ClientRefConflictError(
                "client_doc_ref is unavailable or conflicts with an existing record"
            )
        if existing["content_hash"] != content_hash:
            raise ClientRefConflictError(
                "client_doc_ref already exists with different content; "
                "use PATCH /documents/{document_id} to update content"
            )
        return (
            DocumentSubmitResponse(
                document_id=str(existing["_id"]),
                user_id=existing["user_id"],
                status=DocumentStatus(existing["status"]),
                content_version=int(existing["content_version"]),
                content_hash=existing["content_hash"],
                client_doc_ref=existing.get("client_doc_ref"),
                cache_hit=bool(existing.get("cache_hit", False)),
                idempotent_replay=True,
            ),
            200,
        )

    async def patch_document(
        self,
        *,
        document_id: str,
        caller_user_id: str,
        payload: DocumentPatchRequest,
    ) -> DocumentResponse:
        """Replace content in place, bumping content_version and reprocessing safely."""
        existing = await self._repo.get_by_id_for_user(document_id, caller_user_id)
        if existing is None:
            raise DocumentNotFoundError(f"Document '{document_id}' not found")

        new_hash = compute_content_hash(payload.content)
        cached = await self._cache.get_cached_result(new_hash)

        was_active = existing.get("status") in ACTIVE_PIPELINE_STATUSES
        slot_acquired_now = False

        if cached is None and not was_active:
            # Re-entering active pipeline from completed/failed counts toward the 3-doc cap.
            await self._rate_limiter.acquire_slot(caller_user_id, document_id)
            slot_acquired_now = True

        try:
            updated = await self._repo.patch_content_cas(
                document_id=document_id,
                user_id=caller_user_id,
                new_content=payload.content,
                new_hash=new_hash,
                expected_version=payload.expected_version,
                cached_result=cached,
            )
        except Exception:
            if slot_acquired_now:
                await self._rate_limiter.release_slot(caller_user_id, document_id)
            raise

        if updated is None:
            if slot_acquired_now:
                await self._rate_limiter.release_slot(caller_user_id, document_id)
            raise DocumentNotFoundError(f"Document '{document_id}' not found")

        if cached is not None:
            if was_active:
                await self._rate_limiter.release_slot(caller_user_id, document_id)
        else:
            await self.notify_worker(document_id)

        return DocumentResponse.from_mongo(updated)

    async def get_document(
        self, *, document_id: str, caller_user_id: str
    ) -> DocumentResponse:
        """Fetch a single document owned by caller_user_id."""
        doc = await self._repo.get_by_id_for_user(document_id, caller_user_id)
        if doc is None:
            raise DocumentNotFoundError(f"Document '{document_id}' not found")
        return DocumentResponse.from_mongo(doc)

    async def get_by_ref(
        self, *, client_doc_ref: str, caller_user_id: str
    ) -> DocumentResponse:
        """Lookup a document by external client_doc_ref via unique partial index."""
        doc = await self._repo.get_by_ref_for_user(client_doc_ref, caller_user_id)
        if doc is None:
            raise DocumentNotFoundError(
                f"Document with client_doc_ref '{client_doc_ref}' not found"
            )
        return DocumentResponse.from_mongo(doc)

    async def list_user_documents(
        self,
        *,
        target_user_id: str,
        caller_user_id: str,
        page: int,
        page_size: int,
        status: DocumentStatus | None = None,
    ) -> DocumentListResponse:
        """List paginated documents newest-first strictly scoped to owner."""
        if target_user_id != caller_user_id:
            raise DocumentNotFoundError(f"User '{target_user_id}' documents not found")

        items, total = await self._repo.list_for_user(
            user_id=caller_user_id,
            page=page,
            page_size=page_size,
            status=status,
        )
        total_pages = math.ceil(total / page_size) if total > 0 else 0
        return DocumentListResponse(
            items=[DocumentResponse.from_mongo(d) for d in items],
            pagination=PaginationMeta(
                page=page,
                page_size=page_size,
                total_items=total,
                total_pages=total_pages,
            ),
        )
