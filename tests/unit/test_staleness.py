"""Unit tests for staleness and artifact provenance invariants."""

from app.domain.hashing import compute_content_hash
from app.domain.staleness import evaluate_artifact_provenance


def _base_doc(version: int = 2, content: str = "new content") -> dict:
    return {
        "content_version": version,
        "content_hash": compute_content_hash(content),
        "summary_artifact": None,
        "tags_artifact": None,
    }


def test_matching_artifacts_are_current() -> None:
    doc = _base_doc(version=2, content="v2 body")
    h = doc["content_hash"]
    doc["summary_artifact"] = {
        "text": "summary v2",
        "content_version": 2,
        "content_hash": h,
    }
    doc["tags_artifact"] = {
        "items": ["cohort", "v2"],
        "content_version": 2,
        "content_hash": h,
        "based_on_summary_version": 2,
        "based_on_summary_hash": h,
    }
    prov = evaluate_artifact_provenance(doc)
    assert prov.is_summary_current is True
    assert prov.is_tags_current is True
    assert prov.is_result_current is True
    assert prov.summary == "summary v2"
    assert prov.tags == ["cohort", "v2"]


def test_stale_summary_from_v1_is_rejected_for_v2() -> None:
    doc = _base_doc(version=2, content="v2 body")
    v1_hash = compute_content_hash("v1 body")
    doc["summary_artifact"] = {
        "text": "old summary v1",
        "content_version": 1,
        "content_hash": v1_hash,
    }
    doc["tags_artifact"] = {
        "items": ["old"],
        "content_version": 1,
        "content_hash": v1_hash,
        "based_on_summary_version": 1,
        "based_on_summary_hash": v1_hash,
    }
    prov = evaluate_artifact_provenance(doc)
    assert prov.is_summary_current is False
    assert prov.is_tags_current is False
    assert prov.is_result_current is False
    assert prov.summary is None
    assert prov.tags is None


def test_mixed_version_new_summary_with_old_tags_is_never_exposed() -> None:
    doc = _base_doc(version=2, content="v2 body")
    v2_hash = doc["content_hash"]
    v1_hash = compute_content_hash("v1 body")
    doc["summary_artifact"] = {
        "text": "new summary v2",
        "content_version": 2,
        "content_hash": v2_hash,
    }
    doc["tags_artifact"] = {
        "items": ["stale-v1-tag"],
        "content_version": 1,
        "content_hash": v1_hash,
        "based_on_summary_version": 1,
        "based_on_summary_hash": v1_hash,
    }
    prov = evaluate_artifact_provenance(doc)
    assert prov.is_summary_current is True
    assert prov.summary == "new summary v2"
    assert prov.is_tags_current is False
    assert prov.tags is None
    assert prov.is_result_current is False


def test_tags_with_mismatched_based_on_summary_version_are_rejected() -> None:
    doc = _base_doc(version=2, content="v2 body")
    v2_hash = doc["content_hash"]
    doc["summary_artifact"] = {
        "text": "new summary v2",
        "content_version": 2,
        "content_hash": v2_hash,
    }
    doc["tags_artifact"] = {
        "items": ["bad-lineage"],
        "content_version": 2,
        "content_hash": v2_hash,
        "based_on_summary_version": 1,
        "based_on_summary_hash": v2_hash,
    }
    prov = evaluate_artifact_provenance(doc)
    assert prov.is_summary_current is True
    assert prov.is_tags_current is False
    assert prov.tags is None
    assert prov.is_result_current is False
