"""Integration tests for strict ownership scoping and paginated listing."""

from __future__ import annotations

from httpx import AsyncClient


async def test_ownership_prevents_cross_user_access_with_404(
    client: AsyncClient,
) -> None:
    created = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Private Doc",
            "content": "Confidential alice cohort metrics.",
            "client_doc_ref": "alice-secret-ref",
        },
    )
    assert created.status_code == 201
    doc_id = created.json()["document_id"]

    # Missing X-User-Id -> 401
    assert (await client.get(f"/documents/{doc_id}")).status_code == 401

    # Bob probing alice's doc, nonexistent doc, and malformed id all return 404
    bob_headers = {"X-User-Id": "bob"}
    nonexistent_id = "000000000000000000000000"

    r_other = await client.get(f"/documents/{doc_id}", headers=bob_headers)
    r_missing = await client.get(f"/documents/{nonexistent_id}", headers=bob_headers)
    r_bad_id = await client.get("/documents/not-an-object-id", headers=bob_headers)
    assert r_other.status_code == 404
    assert r_missing.status_code == 404
    assert r_bad_id.status_code == 404

    assert (
        await client.patch(
            f"/documents/{doc_id}",
            headers=bob_headers,
            json={"content": "hijack"},
        )
    ).status_code == 404
    assert (
        await client.get("/documents/by-ref/alice-secret-ref", headers=bob_headers)
    ).status_code == 404
    assert (
        await client.get("/users/alice/documents", headers=bob_headers)
    ).status_code == 404

    # Mismatched X-User-Id on POST -> 403
    mismatch = await client.post(
        "/documents",
        headers=bob_headers,
        json={"user_id": "alice", "title": "Spoof", "content": "Spoof content"},
    )
    assert mismatch.status_code == 403


async def test_list_user_documents_newest_first_with_status_filter(
    client: AsyncClient, pipeline_factory
) -> None:
    repo, pipeline = pipeline_factory()

    ids = []
    for i in range(3):
        r = await client.post(
            "/documents",
            json={
                "user_id": "alice",
                "title": f"List Doc {i}",
                "content": f"Listing test content number {i}.",
            },
        )
        assert r.status_code == 201
        ids.append(r.json()["document_id"])

    # Complete oldest doc (ids[0])
    d0, s0 = await repo.claim_next_stage("w1", 10.0)  # type: ignore[misc]
    await pipeline.process_claimed_stage(d0, s0)
    d0_2, s0_2 = await repo.claim_next_stage("w2", 10.0)  # type: ignore[misc]
    await pipeline.process_claimed_stage(d0_2, s0_2)

    # Newest first pagination
    page_1 = await client.get(
        "/users/alice/documents?page=1&page_size=2",
        headers={"X-User-Id": "alice"},
    )
    assert page_1.status_code == 200
    p1 = page_1.json()
    assert [item["document_id"] for item in p1["items"]] == [ids[2], ids[1]]
    assert p1["pagination"] == {
        "page": 1,
        "page_size": 2,
        "total_items": 3,
        "total_pages": 2,
    }

    # Status filter
    completed = await client.get(
        "/users/alice/documents?status=completed",
        headers={"X-User-Id": "alice"},
    )
    assert completed.status_code == 200
    assert [item["document_id"] for item in completed.json()["items"]] == [ids[0]]
