"""Unit tests for strict Pydantic validation beyond defaults."""

import pytest
from pydantic import ValidationError

from app.schemas.document import DocumentCreateRequest, DocumentPatchRequest


def test_rejects_whitespace_only_title_and_content() -> None:
    with pytest.raises(ValidationError):
        DocumentCreateRequest(user_id="user-1", title="   ", content="valid content")

    with pytest.raises(ValidationError):
        DocumentCreateRequest(user_id="user-1", title="Valid", content="\n\t  ")


def test_rejects_unsafe_identifiers() -> None:
    with pytest.raises(ValidationError):
        DocumentCreateRequest(
            user_id="$ne",
            title="Valid",
            content="Valid content",
        )

    with pytest.raises(ValidationError):
        DocumentCreateRequest(
            user_id="user-1",
            title="Valid",
            content="Valid content",
            client_doc_ref="../escape",
        )


def test_rejects_extra_fields_and_invalid_expected_version() -> None:
    with pytest.raises(ValidationError):
        DocumentCreateRequest(
            user_id="user-1",
            title="Valid",
            content="Valid content",
            unexpected="field",  # type: ignore[call-arg]
        )

    with pytest.raises(ValidationError):
        DocumentPatchRequest(content="new", expected_version=0)
