"""Request and response schemas for Document endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.domain.enums import DocumentStatus, StageStatus
from app.domain.staleness import evaluate_artifact_provenance
from app.schemas.common import PaginationMeta, validate_safe_identifier


def _validate_non_empty_text(value: str, field_name: str, max_len: int) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty or whitespace")
    if len(cleaned) > max_len:
        raise ValueError(f"{field_name} exceeds maximum length of {max_len} characters")
    return cleaned


class DocumentCreateRequest(BaseModel):
    """Payload for POST /documents."""

    model_config = ConfigDict(extra="forbid")

    user_id: str = Field(..., min_length=1, max_length=128)
    title: str = Field(..., min_length=1, max_length=256)
    content: str = Field(..., min_length=1, max_length=100_000)
    client_doc_ref: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("user_id")
    @classmethod
    def _check_user_id(cls, v: str) -> str:
        return validate_safe_identifier(v, "user_id")

    @field_validator("title")
    @classmethod
    def _check_title(cls, v: str) -> str:
        return _validate_non_empty_text(v, "title", 256)

    @field_validator("content")
    @classmethod
    def _check_content(cls, v: str) -> str:
        return _validate_non_empty_text(v, "content", 100_000)

    @field_validator("client_doc_ref")
    @classmethod
    def _check_client_doc_ref(cls, v: str | None) -> str | None:
        if v is None:
            return None
        return validate_safe_identifier(v, "client_doc_ref")


class DocumentPatchRequest(BaseModel):
    """Payload for PATCH /documents/{document_id}."""

    model_config = ConfigDict(extra="forbid")

    content: str = Field(..., min_length=1, max_length=100_000)
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="Optional optimistic concurrency version check.",
    )

    @field_validator("content")
    @classmethod
    def _check_content(cls, v: str) -> str:
        return _validate_non_empty_text(v, "content", 100_000)


class StageErrorSchema(BaseModel):
    """Structured error information captured when a pipeline stage fails."""

    code: str
    message: str
    failed_at: datetime


class StageStateSchema(BaseModel):
    """Execution state for a single pipeline stage."""

    status: StageStatus
    attempts: int = Field(ge=0)
    started_at: datetime | None = None
    completed_at: datetime | None = None
    error: StageErrorSchema | None = None


class PipelineStagesSchema(BaseModel):
    """Explicit stage-by-stage state breakdown."""

    processing: StageStateSchema
    enriching: StageStateSchema


class ResultProvenanceSchema(BaseModel):
    """Explicit version/hash provenance proving derived outputs match current content."""

    content_version: int = Field(ge=1)
    content_hash: str
    summary_version: int | None = None
    summary_hash: str | None = None
    is_summary_current: bool
    tags_version: int | None = None
    tags_hash: str | None = None
    is_tags_current: bool
    is_result_current: bool


class DocumentSubmitResponse(BaseModel):
    """Response returned on POST /documents."""

    document_id: str
    user_id: str
    status: DocumentStatus
    content_version: int
    content_hash: str
    client_doc_ref: str | None = None
    cache_hit: bool = False
    idempotent_replay: bool = False


class DocumentResponse(BaseModel):
    """Full document representation returned by GET, PATCH, and by-ref endpoints."""

    document_id: str
    user_id: str
    title: str
    content: str
    client_doc_ref: str | None = None
    status: DocumentStatus
    content_version: int
    content_hash: str
    stages: PipelineStagesSchema
    summary: str | None = None
    tags: list[str] | None = None
    provenance: ResultProvenanceSchema
    cache_hit: bool = False
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_mongo(cls, doc: dict[str, Any]) -> DocumentResponse:
        """Build API response while enforcing read-side provenance checks."""
        prov = evaluate_artifact_provenance(doc)
        stages_raw = doc["stages"]
        return cls(
            document_id=str(doc["_id"]),
            user_id=doc["user_id"],
            title=doc["title"],
            content=doc["content"],
            client_doc_ref=doc.get("client_doc_ref"),
            status=DocumentStatus(doc["status"]),
            content_version=int(doc["content_version"]),
            content_hash=doc["content_hash"],
            stages=PipelineStagesSchema(
                processing=StageStateSchema(**stages_raw["processing"]),
                enriching=StageStateSchema(**stages_raw["enriching"]),
            ),
            summary=prov.summary,
            tags=prov.tags,
            provenance=ResultProvenanceSchema(
                content_version=int(doc["content_version"]),
                content_hash=doc["content_hash"],
                summary_version=prov.summary_version,
                summary_hash=prov.summary_hash,
                is_summary_current=prov.is_summary_current,
                tags_version=prov.tags_version,
                tags_hash=prov.tags_hash,
                is_tags_current=prov.is_tags_current,
                is_result_current=prov.is_result_current,
            ),
            cache_hit=bool(doc.get("cache_hit", False)),
            created_at=doc["created_at"],
            updated_at=doc["updated_at"],
        )


class DocumentListResponse(BaseModel):
    """Paginated listing response for GET /users/{user_id}/documents."""

    items: list[DocumentResponse]
    pagination: PaginationMeta
