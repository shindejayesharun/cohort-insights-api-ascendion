"""Integration tests for content-hash Redis caching and PATCH cache isolation."""

from __future__ import annotations

from httpx import AsyncClient


async def test_content_cache_hit_and_survival_across_patch(
    client: AsyncClient, pipeline_factory
) -> None:
    repo, pipeline = pipeline_factory()

    content_a = "Alpha cohort telemetry shows steady weekly retention."
    content_b = "Beta cohort telemetry shows strong onboarding conversion."

    # 1. Process content_a fully to populate content cache
    r1 = await client.post(
        "/documents",
        json={"user_id": "alice", "title": "Alpha", "content": content_a},
    )
    assert r1.status_code == 201
    doc_a_id = r1.json()["document_id"]

    c1 = await repo.claim_next_stage("w1", 10.0)
    await pipeline.process_claimed_stage(c1[0], c1[1])  # type: ignore[index]
    c2 = await repo.claim_next_stage("w2", 10.0)
    await pipeline.process_claimed_stage(c2[0], c2[1])  # type: ignore[index]

    # 2. New submission with identical content (different user & whitespace) hits cache immediately
    r2 = await client.post(
        "/documents",
        json={"user_id": "bob", "title": "Alpha Copy", "content": f"  {content_a} \n"},
    )
    assert r2.status_code == 201
    assert r2.json()["status"] == "completed"
    assert r2.json()["cache_hit"] is True

    # 3. PATCH doc_a to uncached content_b -> MUST NOT serve content_a's cached result
    p1 = await client.patch(
        f"/documents/{doc_a_id}",
        headers={"X-User-Id": "alice"},
        json={"content": content_b},
    )
    assert p1.status_code == 200
    p1_body = p1.json()
    assert p1_body["status"] == "queued"
    assert p1_body["cache_hit"] is False
    assert p1_body["content_version"] == 2
    assert p1_body["summary"] is None
    assert p1_body["tags"] is None

    # Finish processing content_b
    b1 = await repo.claim_next_stage("w1", 10.0)
    await pipeline.process_claimed_stage(b1[0], b1[1])  # type: ignore[index]
    b2 = await repo.claim_next_stage("w2", 10.0)
    await pipeline.process_claimed_stage(b2[0], b2[1])  # type: ignore[index]

    # 4. PATCH doc_a back to content_a -> hits content_a's cache with version 3
    p2 = await client.patch(
        f"/documents/{doc_a_id}",
        headers={"X-User-Id": "alice"},
        json={"content": content_a},
    )
    assert p2.status_code == 200
    p2_body = p2.json()
    assert p2_body["status"] == "completed"
    assert p2_body["cache_hit"] is True
    assert p2_body["content_version"] == 3
    assert p2_body["provenance"]["is_result_current"] is True
    assert p2_body["provenance"]["summary_version"] == 3
    assert p2_body["provenance"]["tags_version"] == 3
    assert "Alpha" in p2_body["summary"]
    assert "Beta" not in p2_body["summary"]
