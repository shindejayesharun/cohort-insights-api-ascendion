"""Unit tests for content normalization and SHA-256 hashing."""

from app.domain.hashing import compute_content_hash, normalize_content


def test_normalize_content_handles_line_endings_and_outer_whitespace() -> None:
    assert normalize_content("  hello\r\nworld\r ") == "hello\nworld"


def test_compute_content_hash_is_deterministic_across_whitespace() -> None:
    h1 = compute_content_hash("Cohort insight data\r\nline 2")
    h2 = compute_content_hash("  Cohort insight data\nline 2  ")
    assert h1 == h2
    assert len(h1) == 64


def test_compute_content_hash_differs_on_different_content() -> None:
    assert compute_content_hash("alpha") != compute_content_hash("beta")
