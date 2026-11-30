"""Integration tests for Redis per-user concurrent active job rate limiting."""

from __future__ import annotations

from httpx import AsyncClient


async def test_per_user_rate_limit_enforces_three_active_across_stages(
    client: AsyncClient, pipeline_factory
) -> None:
    repo, pipeline = pipeline_factory()

    doc_ids: list[str] = []
    for i in range(3):
        r = await client.post(
            "/documents",
            json={
                "user_id": "alice",
                "title": f"Doc {i}",
                "content": f"Distinct content payload number {i}.",
            },
        )
        assert r.status_code == 201
        doc_ids.append(r.json()["document_id"])

    # Advance doc 0 into Stage 2 (enriching) so active docs span queued + enriching.
    d0, s0 = await repo.claim_next_stage("w1", 10.0)  # type: ignore[misc]
    await pipeline.process_claimed_stage(d0, s0)

    # 4th active submission must be rejected with 429
    blocked = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Doc 4",
            "content": "Fourth active document should be rate limited.",
        },
    )
    assert blocked.status_code == 429
    assert blocked.headers.get("Retry-After") == "10"
    assert blocked.json()["error_code"] == "RATE_LIMIT_EXCEEDED"

    # Another user ('bob') still has full quota
    bob_ok = await client.post(
        "/documents",
        json={
            "user_id": "bob",
            "title": "Bob Doc",
            "content": "Bob independent quota content.",
        },
    )
    assert bob_ok.status_code == 201

    # PATCHing an already-active document for alice is allowed (stays 3 active)
    patch_active = await client.patch(
        f"/documents/{doc_ids[1]}",
        headers={"X-User-Id": "alice"},
        json={"content": "Updated content for already active doc 1."},
    )
    assert patch_active.status_code == 200

    # Complete doc 0 (Stage 2) -> releases 1 slot -> alice can submit 4th doc
    d0_s2, s0_s2 = await repo.claim_next_stage("w2", 10.0)  # type: ignore[misc]
    await pipeline.process_claimed_stage(d0_s2, s0_s2)

    allowed = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Doc 4 Retry",
            "content": "Fourth active document after slot release.",
        },
    )
    assert allowed.status_code == 201

    # Now alice is back at 3 active (doc 1, doc 2, doc 4); PATCHing completed doc 0 hits 429
    completed_doc_id = str(d0_s2["_id"])
    patch_completed = await client.patch(
        f"/documents/{completed_doc_id}",
        headers={"X-User-Id": "alice"},
        json={"content": "Trying to re-enqueue completed doc while at 3/3 active."},
    )
    assert patch_completed.status_code == 429
