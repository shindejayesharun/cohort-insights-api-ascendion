"""Shared API schemas and identifier validation helpers."""

from __future__ import annotations

import re
from typing import Any

from pydantic import BaseModel, Field

SAFE_IDENTIFIER_REGEX = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@-]{0,127}$")


def validate_safe_identifier(value: str, field_name: str) -> str:
    """Strip and validate identifiers against length and character constraints."""
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty or whitespace")
    if len(cleaned) > 128:
        raise ValueError(f"{field_name} must be at most 128 characters")
    if not SAFE_IDENTIFIER_REGEX.match(cleaned):
        raise ValueError(
            f"{field_name} must start with alphanumeric and contain only "
            "[A-Za-z0-9._:@-]"
        )
    return cleaned


class ErrorDetail(BaseModel):
    """Consistent error payload returned by HTTP exception handlers."""

    error_code: str
    message: str
    details: dict[str, Any] | None = None


class PaginationMeta(BaseModel):
    """Pagination metadata for list endpoints."""

    page: int = Field(ge=1)
    page_size: int = Field(ge=1)
    total_items: int = Field(ge=0)
    total_pages: int = Field(ge=0)
