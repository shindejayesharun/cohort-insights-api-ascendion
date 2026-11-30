"""Document submission, update, status polling, listing, and crosswalk routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status

from app.api.deps import (
    get_document_service,
    get_optional_caller_user_id,
    get_required_caller_user_id,
)
from app.domain.enums import DocumentStatus
from app.schemas.common import validate_safe_identifier
from app.schemas.document import (
    DocumentCreateRequest,
    DocumentListResponse,
    DocumentPatchRequest,
    DocumentResponse,
    DocumentSubmitResponse,
)
from app.services.document_service import DocumentService

router = APIRouter(tags=["documents"])


@router.post(
    "/documents",
    response_model=DocumentSubmitResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        200: {"description": "Idempotent replay for existing client_doc_ref"},
        403: {"description": "X-User-Id header mismatches payload user_id"},
        409: {"description": "Conflicting client_doc_ref"},
        429: {"description": "Per-user active pipeline limit exceeded"},
    },
)
async def submit_document(
    payload: DocumentCreateRequest,
    response: Response,
    caller_user_id: str | None = Depends(get_optional_caller_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentSubmitResponse:
    """Ingest a document, enforce crosswalk & rate limits, and enqueue processing."""
    if caller_user_id is not None and caller_user_id != payload.user_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "error_code": "USER_IDENTITY_MISMATCH",
                "message": "X-User-Id header does not match request body user_id",
            },
        )
    result, status_code = await service.submit_document(payload)
    response.status_code = status_code
    return result


# Registered before /documents/{document_id} for deterministic routing.
@router.get(
    "/documents/by-ref/{client_doc_ref}",
    response_model=DocumentResponse,
    responses={404: {"description": "Document not found or not owned by caller"}},
)
async def lookup_by_ref(
    client_doc_ref: str,
    caller_user_id: str = Depends(get_required_caller_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    """Resolve a document by partner external client_doc_ref via unique index."""
    try:
        clean_ref = validate_safe_identifier(client_doc_ref, "client_doc_ref")
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"error_code": "INVALID_CLIENT_DOC_REF", "message": str(exc)},
        ) from exc

    return await service.get_by_ref(
        client_doc_ref=clean_ref,
        caller_user_id=caller_user_id,
    )


@router.patch(
    "/documents/{document_id}",
    response_model=DocumentResponse,
    responses={
        404: {"description": "Document not found or not owned by caller"},
        409: {"description": "Optimistic concurrency version conflict"},
        429: {"description": "Per-user active pipeline limit exceeded"},
    },
)
async def update_document(
    document_id: str,
    payload: DocumentPatchRequest,
    caller_user_id: str = Depends(get_required_caller_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    """Replace document content in place, bump version, and reprocess from scratch."""
    return await service.patch_document(
        document_id=document_id,
        caller_user_id=caller_user_id,
        payload=payload,
    )


@router.get(
    "/documents/{document_id}",
    response_model=DocumentResponse,
    responses={404: {"description": "Document not found or not owned by caller"}},
)
async def get_document_status(
    document_id: str,
    caller_user_id: str = Depends(get_required_caller_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentResponse:
    """Poll document stage status, derived outputs, and version provenance."""
    return await service.get_document(
        document_id=document_id,
        caller_user_id=caller_user_id,
    )


@router.get(
    "/users/{user_id}/documents",
    response_model=DocumentListResponse,
    responses={404: {"description": "User documents not found or unauthorized"}},
)
async def list_user_documents(
    user_id: str,
    page: int = Query(default=1, ge=1, le=10_000),
    page_size: int = Query(default=20, ge=1, le=100),
    status_filter: DocumentStatus | None = Query(default=None, alias="status"),
    caller_user_id: str = Depends(get_required_caller_user_id),
    service: DocumentService = Depends(get_document_service),
) -> DocumentListResponse:
    """List documents for the owning user newest-first with optional status filter."""
    try:
        clean_user_id = validate_safe_identifier(user_id, "user_id")
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"error_code": "INVALID_USER_ID", "message": str(exc)},
        ) from exc

    return await service.list_user_documents(
        target_user_id=clean_user_id,
        caller_user_id=caller_user_id,
        page=page,
        page_size=page_size,
        status=status_filter,
    )
