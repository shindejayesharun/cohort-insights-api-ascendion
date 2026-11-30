"""Unit tests for FastAPI app wiring, OpenAPI schema, and DocumentResponse mapping."""

from datetime import UTC, datetime

from bson import ObjectId

from app.config import Settings
from app.domain.hashing import compute_content_hash
from app.main import create_app
from app.schemas.document import DocumentResponse


def test_openapi_schema_and_routes_registered() -> None:
    app = create_app(Settings(app_env="test"))
    schema = app.openapi()
    paths = set(schema["paths"].keys())
    assert {
        "/health",
        "/documents",
        "/documents/{document_id}",
        "/documents/by-ref/{client_doc_ref}",
        "/users/{user_id}/documents",
    }.issubset(paths)


def test_document_response_from_mongo_suppresses_stale_artifacts() -> None:
    now = datetime.now(UTC)
    v2_content = "$100 cohort revenue growth"
    v2_hash = compute_content_hash(v2_content)
    v1_hash = compute_content_hash("old v1 content")

    raw_doc = {
        "_id": ObjectId(),
        "user_id": "alice",
        "title": "Revenue",
        "content": v2_content,
        "content_version": 2,
        "content_hash": v2_hash,
        "status": "processing",
        "stages": {
            "processing": {
                "status": "running",
                "attempts": 1,
                "started_at": now,
                "completed_at": None,
                "error": None,
            },
            "enriching": {
                "status": "pending",
                "attempts": 0,
                "started_at": None,
                "completed_at": None,
                "error": None,
            },
        },
        # Even if stale v1 artifacts somehow existed, read-side provenance blocks them.
        "summary_artifact": {
            "text": "stale v1 summary",
            "content_version": 1,
            "content_hash": v1_hash,
        },
        "tags_artifact": {
            "items": ["stale"],
            "content_version": 1,
            "content_hash": v1_hash,
            "based_on_summary_version": 1,
            "based_on_summary_hash": v1_hash,
        },
        "cache_hit": False,
        "created_at": now,
        "updated_at": now,
    }

    resp = DocumentResponse.from_mongo(raw_doc)
    assert resp.summary is None
    assert resp.tags is None
    assert resp.provenance.content_version == 2
    assert resp.provenance.is_summary_current is False
    assert resp.provenance.is_tags_current is False
    assert resp.provenance.is_result_current is False
