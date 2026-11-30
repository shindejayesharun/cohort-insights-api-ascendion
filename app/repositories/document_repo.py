"""MongoDB repository for documents, atomic CAS updates, and worker leasing."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import DESCENDING, ReturnDocument
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import DuplicateKeyError

from app.db.mongo import DOCUMENTS_COLLECTION
from app.domain.enums import (
    ACTIVE_PIPELINE_STATUSES,
    DocumentStatus,
    StageName,
    StageStatus,
)


class DuplicateClientRefError(Exception):
    """Raised when inserting a duplicate client_doc_ref."""


class VersionConflictError(Exception):
    """Raised when an optimistic concurrency expected_version check fails."""

    def __init__(self, current_version: int) -> None:
        self.current_version = current_version
        super().__init__(f"Version conflict: current version is {current_version}")


def _pending_stages() -> dict[str, Any]:
    return {
        StageName.PROCESSING.value: {
            "status": StageStatus.PENDING.value,
            "attempts": 0,
            "started_at": None,
            "completed_at": None,
            "error": None,
        },
        StageName.ENRICHING.value: {
            "status": StageStatus.PENDING.value,
            "attempts": 0,
            "started_at": None,
            "completed_at": None,
            "error": None,
        },
    }


def _completed_stages(now: datetime) -> dict[str, Any]:
    return {
        StageName.PROCESSING.value: {
            "status": StageStatus.COMPLETED.value,
            "attempts": 0,
            "started_at": now,
            "completed_at": now,
            "error": None,
        },
        StageName.ENRICHING.value: {
            "status": StageStatus.COMPLETED.value,
            "attempts": 0,
            "started_at": now,
            "completed_at": now,
            "error": None,
        },
    }


def parse_object_id(raw_id: str) -> ObjectId | None:
    """Parse a MongoDB ObjectId safely, returning None if malformed."""
    try:
        return ObjectId(raw_id)
    except (InvalidId, TypeError):
        return None


class DocumentRepository:
    """Encapsulates all MongoDB queries and atomic CAS state transitions."""

    def __init__(self, db: AsyncDatabase) -> None:
        self._col: AsyncCollection = db[DOCUMENTS_COLLECTION]

    async def insert_new_document(
        self,
        *,
        user_id: str,
        title: str,
        content: str,
        content_hash: str,
        client_doc_ref: str | None,
        cached_result: dict[str, Any] | None = None,
        doc_id: ObjectId | None = None,
    ) -> dict[str, Any]:
        """Insert a new document (queued or immediately completed on cache hit)."""
        now = datetime.now(UTC)
        if cached_result is not None:
            status = DocumentStatus.COMPLETED.value
            stages = _completed_stages(now)
            summary_artifact = {
                "text": cached_result["summary"],
                "content_version": 1,
                "content_hash": content_hash,
                "generated_at": now,
            }
            tags_artifact = {
                "items": list(cached_result["tags"]),
                "content_version": 1,
                "content_hash": content_hash,
                "based_on_summary_version": 1,
                "based_on_summary_hash": content_hash,
                "generated_at": now,
            }
            cache_hit = True
        else:
            status = DocumentStatus.QUEUED.value
            stages = _pending_stages()
            summary_artifact = None
            tags_artifact = None
            cache_hit = False

        doc: dict[str, Any] = {
            "_id": doc_id or ObjectId(),
            "user_id": user_id,
            "title": title,
            "content": content,
            "content_version": 1,
            "content_hash": content_hash,
            "status": status,
            "stages": stages,
            "summary_artifact": summary_artifact,
            "tags_artifact": tags_artifact,
            "cache_hit": cache_hit,
            "claim": None,
            "created_at": now,
            "updated_at": now,
        }
        if client_doc_ref is not None:
            doc["client_doc_ref"] = client_doc_ref

        try:
            await self._col.insert_one(doc)
        except DuplicateKeyError as exc:
            raise DuplicateClientRefError(
                f"Document with client_doc_ref '{client_doc_ref}' already exists"
            ) from exc

        return doc

    async def get_by_id_for_user(self, document_id: str, user_id: str) -> dict[str, Any] | None:
        """Fetch document by id scoped strictly to the owning user_id."""
        oid = parse_object_id(document_id)
        if oid is None:
            return None
        return await self._col.find_one({"_id": oid, "user_id": user_id})

    async def get_by_ref_for_user(
        self, client_doc_ref: str, user_id: str
    ) -> dict[str, Any] | None:
        """Fetch document by external client_doc_ref scoped to owning user_id."""
        return await self._col.find_one(
            {"client_doc_ref": client_doc_ref, "user_id": user_id},
            hint="uq_client_doc_ref",
        )

    async def get_by_ref_internal(self, client_doc_ref: str) -> dict[str, Any] | None:
        """Internal lookup by unique client_doc_ref for crosswalk conflict checks."""
        return await self._col.find_one({"client_doc_ref": client_doc_ref})

    async def list_for_user(
        self,
        *,
        user_id: str,
        page: int,
        page_size: int,
        status: DocumentStatus | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return newest-first paginated documents for a user and total count."""
        query: dict[str, Any] = {"user_id": user_id}
        if status is not None:
            query["status"] = status.value

        total = await self._col.count_documents(query)
        if total == 0:
            return [], 0

        skip = (page - 1) * page_size
        cursor = (
            self._col.find(query)
            .sort([("created_at", DESCENDING), ("_id", DESCENDING)])
            .skip(skip)
            .limit(page_size)
        )
        items = await cursor.to_list(length=page_size)
        return items, total

    async def count_active_for_user(self, user_id: str) -> int:
        """Count active pipeline documents for a user (Redis fallback)."""
        return await self._col.count_documents(
            {"user_id": user_id, "status": {"$in": list(ACTIVE_PIPELINE_STATUSES)}}
        )

    async def patch_content_cas(
        self,
        *,
        document_id: str,
        user_id: str,
        new_content: str,
        new_hash: str,
        expected_version: int | None = None,
        cached_result: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Atomically replace content, increment content_version, and reset/fill artifacts.

        Uses a single-document MongoDB aggregation pipeline update so content_version
        increment and artifact version stamping occur atomically in one write.
        """
        oid = parse_object_id(document_id)
        if oid is None:
            return None

        now = datetime.now(UTC)
        query: dict[str, Any] = {"_id": oid, "user_id": user_id}
        if expected_version is not None:
            query["content_version"] = expected_version

        next_version_expr = {"$add": ["$content_version", 1]}

        if cached_result is not None:
            set_stage: dict[str, Any] = {
                "content": {"$literal": new_content},
                "content_hash": new_hash,
                "content_version": next_version_expr,
                "status": DocumentStatus.COMPLETED.value,
                "stages": _completed_stages(now),
                "summary_artifact": {
                    "text": {"$literal": cached_result["summary"]},
                    "content_version": next_version_expr,
                    "content_hash": new_hash,
                    "generated_at": now,
                },
                "tags_artifact": {
                    "items": {"$literal": list(cached_result["tags"])},
                    "content_version": next_version_expr,
                    "content_hash": new_hash,
                    "based_on_summary_version": next_version_expr,
                    "based_on_summary_hash": new_hash,
                    "generated_at": now,
                },
                "cache_hit": True,
                "claim": None,
                "updated_at": now,
            }
            update_spec: Any = [{"$set": set_stage}]
        else:
            update_spec = {
                "$set": {
                    "content": new_content,
                    "content_hash": new_hash,
                    "status": DocumentStatus.QUEUED.value,
                    "stages": _pending_stages(),
                    "summary_artifact": None,
                    "tags_artifact": None,
                    "cache_hit": False,
                    "claim": None,
                    "updated_at": now,
                },
                "$inc": {"content_version": 1},
            }

        updated = await self._col.find_one_and_update(
            query,
            update_spec,
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            return updated

        if expected_version is not None:
            existing = await self._col.find_one(
                {"_id": oid, "user_id": user_id}, {"content_version": 1}
            )
            if existing is not None:
                raise VersionConflictError(int(existing["content_version"]))

        return None

    async def claim_next_stage(
        self, worker_id: str, lease_seconds: float
    ) -> tuple[dict[str, Any], StageName] | None:
        """Atomically lease the next available Stage 2 or Stage 1 job."""
        now = datetime.now(UTC)
        lease_expires = now + timedelta(seconds=lease_seconds)

        # Prefer advancing Stage 2 (enriching) jobs first to finish partial work.
        stage_2_token = str(uuid4())
        stage_2_query = {
            "$or": [
                {
                    "status": DocumentStatus.ENRICHING.value,
                    "stages.enriching.status": StageStatus.PENDING.value,
                },
                {
                    "status": DocumentStatus.ENRICHING.value,
                    "stages.enriching.status": StageStatus.RUNNING.value,
                    "claim.lease_expires_at": {"$lte": now},
                },
            ]
        }
        stage_2_doc = await self._col.find_one_and_update(
            stage_2_query,
            {
                "$set": {
                    "stages.enriching.status": StageStatus.RUNNING.value,
                    "stages.enriching.started_at": now,
                    "stages.enriching.error": None,
                    "claim": {
                        "token": stage_2_token,
                        "worker_id": worker_id,
                        "stage": StageName.ENRICHING.value,
                        "claimed_at": now,
                        "lease_expires_at": lease_expires,
                    },
                    "updated_at": now,
                }
            },
            sort=[("updated_at", 1)],
            return_document=ReturnDocument.AFTER,
        )
        if stage_2_doc is not None:
            return stage_2_doc, StageName.ENRICHING

        stage_1_token = str(uuid4())
        stage_1_query = {
            "$or": [
                {"status": DocumentStatus.QUEUED.value},
                {
                    "status": DocumentStatus.PROCESSING.value,
                    "stages.processing.status": StageStatus.RUNNING.value,
                    "claim.lease_expires_at": {"$lte": now},
                },
            ]
        }
        stage_1_doc = await self._col.find_one_and_update(
            stage_1_query,
            {
                "$set": {
                    "status": DocumentStatus.PROCESSING.value,
                    "stages.processing.status": StageStatus.RUNNING.value,
                    "stages.processing.started_at": now,
                    "stages.processing.error": None,
                    "claim": {
                        "token": stage_1_token,
                        "worker_id": worker_id,
                        "stage": StageName.PROCESSING.value,
                        "claimed_at": now,
                        "lease_expires_at": lease_expires,
                    },
                    "updated_at": now,
                }
            },
            sort=[("updated_at", 1)],
            return_document=ReturnDocument.AFTER,
        )
        if stage_1_doc is not None:
            return stage_1_doc, StageName.PROCESSING

        return None

    async def record_stage_attempt(
        self,
        *,
        document_id: ObjectId,
        expected_version: int,
        claim_token: str,
        stage: StageName,
        lease_seconds: float,
        last_error: dict[str, Any] | None = None,
    ) -> bool:
        """Increment attempt count and extend lease while fenced on version & claim token."""
        now = datetime.now(UTC)
        update_doc: dict[str, Any] = {
            "$inc": {f"stages.{stage.value}.attempts": 1},
            "$set": {
                "claim.lease_expires_at": now + timedelta(seconds=lease_seconds),
                "updated_at": now,
            },
        }
        if last_error is not None:
            update_doc["$set"][f"stages.{stage.value}.error"] = last_error

        res = await self._col.update_one(
            {
                "_id": document_id,
                "content_version": expected_version,
                "claim.token": claim_token,
                f"stages.{stage.value}.status": StageStatus.RUNNING.value,
            },
            update_doc,
        )
        return res.matched_count == 1

    async def complete_stage_1(
        self,
        *,
        document_id: ObjectId,
        expected_version: int,
        expected_hash: str,
        claim_token: str,
        summary_text: str,
    ) -> dict[str, Any] | None:
        """Atomically persist Stage 1 summary and advance to enriching if version/claim match."""
        now = datetime.now(UTC)
        return await self._col.find_one_and_update(
            {
                "_id": document_id,
                "content_version": expected_version,
                "content_hash": expected_hash,
                "claim.token": claim_token,
                "stages.processing.status": StageStatus.RUNNING.value,
            },
            {
                "$set": {
                    "status": DocumentStatus.ENRICHING.value,
                    "stages.processing.status": StageStatus.COMPLETED.value,
                    "stages.processing.completed_at": now,
                    "stages.processing.error": None,
                    "summary_artifact": {
                        "text": summary_text,
                        "content_version": expected_version,
                        "content_hash": expected_hash,
                        "generated_at": now,
                    },
                    "claim": None,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )

    async def complete_stage_2(
        self,
        *,
        document_id: ObjectId,
        expected_version: int,
        expected_hash: str,
        claim_token: str,
        tags: list[str],
    ) -> dict[str, Any] | None:
        """Atomically persist Stage 2 tags only if summary & doc versions still match."""
        now = datetime.now(UTC)
        return await self._col.find_one_and_update(
            {
                "_id": document_id,
                "content_version": expected_version,
                "content_hash": expected_hash,
                "summary_artifact.content_version": expected_version,
                "summary_artifact.content_hash": expected_hash,
                "claim.token": claim_token,
                "stages.enriching.status": StageStatus.RUNNING.value,
            },
            {
                "$set": {
                    "status": DocumentStatus.COMPLETED.value,
                    "stages.enriching.status": StageStatus.COMPLETED.value,
                    "stages.enriching.completed_at": now,
                    "stages.enriching.error": None,
                    "tags_artifact": {
                        "items": tags,
                        "content_version": expected_version,
                        "content_hash": expected_hash,
                        "based_on_summary_version": expected_version,
                        "based_on_summary_hash": expected_hash,
                        "generated_at": now,
                    },
                    "claim": None,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )

    async def fail_stage(
        self,
        *,
        document_id: ObjectId,
        expected_version: int,
        claim_token: str,
        stage: StageName,
        error_code: str,
        error_message: str,
    ) -> dict[str, Any] | None:
        """Mark a specific stage and overall doc failed, preserving prior stage progress."""
        now = datetime.now(UTC)
        return await self._col.find_one_and_update(
            {
                "_id": document_id,
                "content_version": expected_version,
                "claim.token": claim_token,
                f"stages.{stage.value}.status": StageStatus.RUNNING.value,
            },
            {
                "$set": {
                    "status": DocumentStatus.FAILED.value,
                    f"stages.{stage.value}.status": StageStatus.FAILED.value,
                    f"stages.{stage.value}.error": {
                        "code": error_code,
                        "message": error_message,
                        "failed_at": now,
                    },
                    "claim": None,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )
