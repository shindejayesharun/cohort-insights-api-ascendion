"""Deterministic content normalization and SHA-256 hashing."""

from __future__ import annotations

import hashlib


def normalize_content(content: str) -> str:
    """Normalize line endings and outer whitespace for deterministic hashing."""
    return content.replace("\r\n", "\n").replace("\r", "\n").strip()


def compute_content_hash(content: str) -> str:
    """Return lowercase SHA-256 hex digest of normalized content."""
    normalized = normalize_content(content)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()
