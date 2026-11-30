"""Integration tests for staleness guarantees and concurrent PATCH races."""

from __future__ import annotations

import asyncio

from httpx import AsyncClient

from app.domain.enums import StageName


async def test_patch_mid_flight_fences_stale_worker_and_prevents_mixed_versions(
    client: AsyncClient, pipeline_factory
) -> None:
    repo, pipeline = pipeline_factory(stage_1_delay=0.15, stage_2_delay=0.02)

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Race Doc",
            "content": "Original version one alpha content for processing.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    # Worker 1 claims v1 Stage 1
    claimed_v1 = await repo.claim_next_stage("w-v1", 10.0)
    assert claimed_v1 is not None
    doc_v1, stage_v1 = claimed_v1
    assert stage_v1 == StageName.PROCESSING
    assert doc_v1["content_version"] == 1

    # Start v1 processing in background while PATCH updates content to v2
    worker_task = asyncio.create_task(pipeline.process_claimed_stage(doc_v1, stage_v1))
    await asyncio.sleep(0.03)

    patch_resp = await client.patch(
        f"/documents/{doc_id}",
        headers={"X-User-Id": "alice"},
        json={"content": "Updated version two beta content after patch."},
    )
    assert patch_resp.status_code == 200
    patch_body = patch_resp.json()
    assert patch_body["content_version"] == 2
    assert patch_body["status"] == "queued"
    assert patch_body["summary"] is None
    assert patch_body["tags"] is None
    assert patch_body["provenance"]["is_result_current"] is False

    # Wait for stale v1 worker to finish sleeping and attempt its CAS write
    await worker_task

    # Stale v1 write MUST have been rejected; document remains queued at v2 with no v1 summary
    after_stale = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    assert after_stale.status_code == 200
    after_body = after_stale.json()
    assert after_body["content_version"] == 2
    assert after_body["status"] == "queued"
    assert after_body["summary"] is None
    assert after_body["tags"] is None
    assert after_body["provenance"]["is_summary_current"] is False

    # Now process v2 cleanly through Stage 1 & Stage 2
    c1 = await repo.claim_next_stage("w-v2-s1", 10.0)
    assert c1 is not None
    await pipeline.process_claimed_stage(c1[0], c1[1])

    c2 = await repo.claim_next_stage("w-v2-s2", 10.0)
    assert c2 is not None
    await pipeline.process_claimed_stage(c2[0], c2[1])

    final = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    final_body = final.json()
    assert final_body["status"] == "completed"
    assert final_body["content_version"] == 2
    assert "beta" in final_body["summary"]
    assert "alpha" not in final_body["summary"]
    assert final_body["provenance"]["summary_version"] == 2
    assert final_body["provenance"]["tags_version"] == 2
    assert final_body["provenance"]["is_result_current"] is True


async def test_concurrent_patches_with_expected_version_optimistic_concurrency(
    client: AsyncClient,
) -> None:
    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "OCC Doc",
            "content": "Initial content v1.",
        },
    )
    doc_id = resp.json()["document_id"]

    r1, r2 = await asyncio.gather(
        client.patch(
            f"/documents/{doc_id}",
            headers={"X-User-Id": "alice"},
            json={"content": "Branch A content", "expected_version": 1},
        ),
        client.patch(
            f"/documents/{doc_id}",
            headers={"X-User-Id": "alice"},
            json={"content": "Branch B content", "expected_version": 1},
        ),
    )

    statuses = sorted([r1.status_code, r2.status_code])
    assert statuses == [200, 409]
    conflict_resp = r1 if r1.status_code == 409 else r2
    assert conflict_resp.json()["error_code"] == "VERSION_CONFLICT"
    assert conflict_resp.json()["details"]["current_version"] == 2
