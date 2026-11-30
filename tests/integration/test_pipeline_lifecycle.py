"""Integration tests for end-to-end pipeline, partial failure, and retry backoff."""

from __future__ import annotations

import random

from httpx import AsyncClient

from app.domain.enums import StageName


class _SequenceRandom(random.Random):
    """Deterministic RNG yielding preset floats from random()."""

    def __init__(self, values: list[float]) -> None:
        super().__init__(0)
        self._values = list(values)

    def random(self) -> float:
        if self._values:
            return self._values.pop(0)
        return 0.99

    def uniform(self, a: float, b: float) -> float:
        return a


async def test_full_two_stage_pipeline_lifecycle(
    client: AsyncClient, pipeline_factory
) -> None:
    repo, pipeline = pipeline_factory()

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Cohort Retention Report",
            "content": "Enterprise cohort retention rose twelve percent quarter over quarter.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]
    assert resp.json()["status"] == "queued"

    # Stage 1: processing
    claimed_1 = await repo.claim_next_stage("w1", 10.0)
    assert claimed_1 is not None
    doc_1, stage_1 = claimed_1
    assert stage_1 == StageName.PROCESSING
    await pipeline.process_claimed_stage(doc_1, stage_1)

    mid = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    assert mid.status_code == 200
    mid_body = mid.json()
    assert mid_body["status"] == "enriching"
    assert mid_body["stages"]["processing"]["status"] == "completed"
    assert mid_body["stages"]["enriching"]["status"] == "pending"
    assert mid_body["provenance"]["is_summary_current"] is True
    assert mid_body["provenance"]["is_tags_current"] is False
    assert mid_body["provenance"]["is_result_current"] is False
    assert mid_body["summary"] is not None
    assert mid_body["tags"] is None

    # Stage 2: enriching
    claimed_2 = await repo.claim_next_stage("w2", 10.0)
    assert claimed_2 is not None
    doc_2, stage_2 = claimed_2
    assert stage_2 == StageName.ENRICHING
    await pipeline.process_claimed_stage(doc_2, stage_2)

    done = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    assert done.status_code == 200
    done_body = done.json()
    assert done_body["status"] == "completed"
    assert done_body["stages"]["processing"]["status"] == "completed"
    assert done_body["stages"]["enriching"]["status"] == "completed"
    assert done_body["provenance"]["is_result_current"] is True
    assert done_body["provenance"]["summary_version"] == 1
    assert done_body["provenance"]["tags_version"] == 1
    assert isinstance(done_body["tags"], list) and len(done_body["tags"]) > 0


async def test_stage_2_failure_preserves_stage_1_summary_and_retries_with_backoff(
    client: AsyncClient, pipeline_factory
) -> None:
    # Stage 1 succeeds (0.99), Stage 2 fails both attempts (0.01, 0.01) with failure_rate=0.5
    rng_fail = _SequenceRandom([0.99, 0.01, 0.01])
    repo, pipeline_fail = pipeline_factory(failure_rate=0.5, max_retries=1, rng=rng_fail)

    resp = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Partial Failure Test",
            "content": "Testing partial progress preservation across pipeline stages.",
        },
    )
    assert resp.status_code == 201
    doc_id = resp.json()["document_id"]

    doc_1, stage_1 = await repo.claim_next_stage("w1", 10.0)  # type: ignore[misc]
    await pipeline_fail.process_claimed_stage(doc_1, stage_1)

    doc_2, stage_2 = await repo.claim_next_stage("w2", 10.0)  # type: ignore[misc]
    await pipeline_fail.process_claimed_stage(doc_2, stage_2)

    failed = await client.get(f"/documents/{doc_id}", headers={"X-User-Id": "alice"})
    assert failed.status_code == 200
    body = failed.json()
    assert body["status"] == "failed"
    assert body["stages"]["processing"]["status"] == "completed"
    assert body["stages"]["enriching"]["status"] == "failed"
    assert body["stages"]["enriching"]["attempts"] == 2
    assert body["stages"]["enriching"]["error"]["code"] == "ENRICHING_SIMULATED_FAILURE"
    # Stage 1 summary is preserved and still provably current!
    assert body["summary"] is not None
    assert body["provenance"]["is_summary_current"] is True
    assert body["tags"] is None
    assert body["provenance"]["is_tags_current"] is False

    # Verify retry with backoff recovers when second attempt succeeds (0.01 fail -> 0.99 pass)
    rng_recover = _SequenceRandom([0.99, 0.01, 0.99])
    _, pipeline_recover = pipeline_factory(failure_rate=0.5, max_retries=2, rng=rng_recover)

    resp2 = await client.post(
        "/documents",
        json={
            "user_id": "alice",
            "title": "Retry Recovery Test",
            "content": "Unique content for testing exponential backoff retry recovery.",
        },
    )
    doc2_id = resp2.json()["document_id"]
    d1, s1 = await repo.claim_next_stage("w1", 10.0)  # type: ignore[misc]
    await pipeline_recover.process_claimed_stage(d1, s1)
    d2, s2 = await repo.claim_next_stage("w2", 10.0)  # type: ignore[misc]
    await pipeline_recover.process_claimed_stage(d2, s2)

    recovered = await client.get(f"/documents/{doc2_id}", headers={"X-User-Id": "alice"})
    assert recovered.status_code == 200
    rec_body = recovered.json()
    assert rec_body["status"] == "completed"
    assert rec_body["stages"]["enriching"]["attempts"] == 2
    assert rec_body["provenance"]["is_result_current"] is True
