"""Integration tests for partner crosswalk (client_doc_ref) and index usage."""

from __future__ import annotations

from httpx import AsyncClient

from app.db.mongo import DOCUMENTS_COLLECTION


async def test_by_ref_lookup_uses_mongodb_index_not_collection_scan(
    client: AsyncClient, app_instance
) -> None:
    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Crosswalk Doc",
            "content": "Partner reference document content.",
            "client_doc_ref": "partner-ref-001",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    lookup = await client.get(
        "/documents/by-ref/partner-ref-001",
        headers={"X-User-Id": "alice"},
    )
    assert lookup.status_code == 200
    assert lookup.json()["document_id"] == doc_id
    assert lookup.json()["client_doc_ref"] == "partner-ref-001"

    # Verify query planner uses IXSCAN on uq_client_doc_ref, never COLLSCAN.
    col = app_instance.state.mongo_db[DOCUMENTS_COLLECTION]
    explain = await col.find(
        {"client_doc_ref": "partner-ref-001", "user_id": "alice"}
    ).hint("uq_client_doc_ref").explain()
    winning_plan = str(explain["queryPlanner"]["winningPlan"])
    assert "IXSCAN" in winning_plan
    assert "COLLSCAN" not in winning_plan
    assert "uq_client_doc_ref" in winning_plan


async def test_repeat_client_doc_ref_idempotent_vs_conflict(
    client: AsyncClient,
) -> None:
    first = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Partner Ref",
            "content": "Exact initial content.",
            "client_doc_ref": "partner-ref-xyz",
        },
    )
    assert first.status_code == 201
    first_id = first.json()["document_id"]

    # Same user + same ref + same content -> idempotent 200 replay
    replay = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Partner Ref",
            "content": "Exact initial content.",
            "client_doc_ref": "partner-ref-xyz",
        },
    )
    assert replay.status_code == 200
    assert replay.json()["document_id"] == first_id
    assert replay.json()["idempotent_replay"] is True

    # Same user + same ref + different content -> 409 Conflict
    conflict = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Partner Ref",
            "content": "Different conflicting content!",
            "client_doc_ref": "partner-ref-xyz",
        },
    )
    assert conflict.status_code == 409
    assert conflict.json()["error_code"] == "CLIENT_DOC_REF_CONFLICT"

    # Different user + same ref -> 409 Conflict without leaking alice's doc id
    other_user = await client.post(
        "/documents",
        json={
            "user_id": "bob",
            "title": "Bob Ref",
            "content": "Exact initial content.",
            "client_doc_ref": "partner-ref-xyz",
        },
    )
    assert other_user.status_code == 409
    assert first_id not in other_user.text
