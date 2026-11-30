"""Domain enumerations for document and pipeline stage states."""

from enum import StrEnum


class DocumentStatus(StrEnum):
    """Overall lifecycle status of a document."""

    QUEUED = "queued"
    PROCESSING = "processing"
    ENRICHING = "enriching"
    COMPLETED = "completed"
    FAILED = "failed"


ACTIVE_PIPELINE_STATUSES: tuple[str, ...] = (
    DocumentStatus.QUEUED.value,
    DocumentStatus.PROCESSING.value,
    DocumentStatus.ENRICHING.value,
)


class StageName(StrEnum):
    """Pipeline stage identifiers."""

    PROCESSING = "processing"
    ENRICHING = "enriching"


class StageStatus(StrEnum):
    """Execution status for an individual pipeline stage."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
