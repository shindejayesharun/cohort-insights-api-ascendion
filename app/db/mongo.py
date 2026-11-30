"""MongoDB async client management, index creation, and health check."""

from __future__ import annotations

import logging
import time

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, IndexModel
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

logger = logging.getLogger(__name__)

DOCUMENTS_COLLECTION = "documents"


def create_mongo_client(uri: str) -> AsyncMongoClient:
    """Create a timezone-aware async MongoDB client."""
    return AsyncMongoClient(
        uri,
        tz_aware=True,
        serverSelectionTimeoutMS=3000,
        connectTimeoutMS=3000,
    )


async def ensure_indexes(db: AsyncDatabase) -> None:
    """Create all required MongoDB indexes idempotently."""
    collection = db[DOCUMENTS_COLLECTION]
    indexes = [
        IndexModel(
            [
                ("user_id", ASCENDING),
                ("status", ASCENDING),
                ("created_at", DESCENDING),
                ("_id", DESCENDING),
            ],
            name="ix_user_status_created",
        ),
        IndexModel(
            [
                ("user_id", ASCENDING),
                ("created_at", DESCENDING),
                ("_id", DESCENDING),
            ],
            name="ix_user_created",
        ),
        IndexModel(
            [("client_doc_ref", ASCENDING)],
            name="uq_client_doc_ref",
            unique=True,
            partialFilterExpression={"client_doc_ref": {"$type": "string"}},
        ),
        IndexModel(
            [("content_hash", ASCENDING)],
            name="ix_content_hash",
        ),
        IndexModel(
            [
                ("status", ASCENDING),
                ("claim.lease_expires_at", ASCENDING),
                ("updated_at", ASCENDING),
            ],
            name="ix_worker_claim",
        ),
    ]
    created = await collection.create_indexes(indexes)
    logger.info("MongoDB indexes ensured", extra={"indexes": created})


async def ping_mongo(client: AsyncMongoClient) -> tuple[bool, float | None, str | None]:
    """Check MongoDB connectivity and return (ok, latency_ms, error_detail)."""
    start = time.perf_counter()
    try:
        await client.admin.command("ping")
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
        return True, latency_ms, None
    except PyMongoError as exc:
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
        logger.warning("MongoDB health ping failed", extra={"error": str(exc)})
        return False, latency_ms, str(exc)
