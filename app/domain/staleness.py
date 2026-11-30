"""Pure staleness and provenance verification functions.

Every derived artifact (Stage 1 summary, Stage 2 tags) stores the exact
content_version and content_hash of the source content that produced it,
and Stage 2 additionally records based_on_summary_version/hash.

Readers verify provenance against the document's current content_version and
content_hash rather than trusting an unanchored boolean flag.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class ProvenanceEvaluation:
    """Verified provenance state for a document's derived artifacts."""

    summary: str | None
    summary_version: int | None
    summary_hash: str | None
    is_summary_current: bool
    tags: list[str] | None
    tags_version: int | None
    tags_hash: str | None
    is_tags_current: bool
    is_result_current: bool


def evaluate_artifact_provenance(doc: dict[str, Any]) -> ProvenanceEvaluation:
    """Verify whether stored summary and tags strictly match current content."""
    current_version: int = int(doc["content_version"])
    current_hash: str = str(doc["content_hash"])

    summary_art = doc.get("summary_artifact")
    tags_art = doc.get("tags_artifact")

    is_summary_current = (
        isinstance(summary_art, dict)
        and summary_art.get("content_version") == current_version
        and summary_art.get("content_hash") == current_hash
        and isinstance(summary_art.get("text"), str)
    )

    summary_text = summary_art["text"] if is_summary_current else None
    summary_version = summary_art.get("content_version") if is_summary_current else None
    summary_hash = summary_art.get("content_hash") if is_summary_current else None

    # Tags are valid ONLY if summary is current for the same version/hash
    # AND tags were computed directly from that exact summary version/hash.
    is_tags_current = (
        is_summary_current
        and isinstance(tags_art, dict)
        and tags_art.get("content_version") == current_version
        and tags_art.get("content_hash") == current_hash
        and tags_art.get("based_on_summary_version") == current_version
        and tags_art.get("based_on_summary_hash") == current_hash
        and isinstance(tags_art.get("items"), list)
    )

    tags_items = list(tags_art["items"]) if is_tags_current else None
    tags_version = tags_art.get("content_version") if is_tags_current else None
    tags_hash = tags_art.get("content_hash") if is_tags_current else None

    return ProvenanceEvaluation(
        summary=summary_text,
        summary_version=summary_version,
        summary_hash=summary_hash,
        is_summary_current=is_summary_current,
        tags=tags_items,
        tags_version=tags_version,
        tags_hash=tags_hash,
        is_tags_current=is_tags_current,
        is_result_current=is_summary_current and is_tags_current,
    )
