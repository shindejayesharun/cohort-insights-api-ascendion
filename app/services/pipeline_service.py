"""Two-stage async pipeline execution with simulated delays, retries, and CAS fencing."""

from __future__ import annotations

import asyncio
import logging
import random
import re
from collections import Counter
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.config import Settings
from app.domain.enums import StageName
from app.repositories.document_repo import DocumentRepository
from app.services.cache_service import ContentCacheService
from app.services.document_service import WORKER_WAKEUP_QUEUE_KEY
from app.services.rate_limit_service import RateLimitService

logger = logging.getLogger(__name__)

_STOPWORDS = frozenset(
    {
        "the", "and", "for", "that", "with", "this", "from", "are", "was", "were",
        "have", "has", "had", "into", "about", "their", "they", "will", "would",
        "could", "should", "there", "which", "when", "where", "what", "your",
        "more", "than", "then", "also", "been", "being", "over", "such", "only",
        "summary", "words", "document", "chars", "title",
    }
)


class SimulatedStageFailure(Exception):
    """Raised when a simulated transient failure occurs in a pipeline stage."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


def generate_mock_summary(title: str, content: str) -> str:
    """Produce a deterministic mock Stage-1 summary from title and content."""
    words = content.split()
    word_count = len(words)
    excerpt = " ".join(words[:30])
    if word_count > 30:
        excerpt += "..."
    return f"Summary of '{title}' ({word_count} words, {len(content)} chars): {excerpt}"


def generate_mock_tags(summary: str) -> list[str]:
    """Produce deterministic keyword tags strictly from the Stage-1 summary."""
    tokens = re.findall(r"[a-zA-Z]{4,}", summary.lower())
    filtered = [tok for tok in tokens if tok not in _STOPWORDS]
    if not filtered:
        return ["general", "cohort-insight"]
    counts = Counter(filtered)
    return [word for word, _ in counts.most_common(5)]


class PipelineService:
    """Executes Stage 1 (processing) and Stage 2 (enriching) safely under concurrency."""

    def __init__(
        self,
        *,
        repo: DocumentRepository,
        cache: ContentCacheService,
        rate_limiter: RateLimitService,
        redis: Redis | None,
        settings: Settings,
        rng: random.Random | None = None,
    ) -> None:
        self._repo = repo
        self._cache = cache
        self._rate_limiter = rate_limiter
        self._redis = redis
        self._settings = settings
        self._rng = rng or random.Random()

    async def process_claimed_stage(
        self, doc: dict[str, Any], stage: StageName
    ) -> None:
        """Execute a claimed stage with retries, backoff, and version fencing."""
        doc_id = doc["_id"]
        user_id = doc["user_id"]
        expected_version = int(doc["content_version"])
        expected_hash = str(doc["content_hash"])
        claim = doc.get("claim") or {}
        claim_token = str(claim.get("token", ""))

        max_attempts = 1 + self._settings.max_stage_retries
        last_error: SimulatedStageFailure | None = None

        for attempt in range(1, max_attempts + 1):
            still_valid = await self._repo.record_stage_attempt(
                document_id=doc_id,
                expected_version=expected_version,
                claim_token=claim_token,
                stage=stage,
                lease_seconds=self._settings.worker_lease_seconds,
            )
            if not still_valid:
                logger.info(
                    "Aborted stale stage attempt because document was updated or reclaimed",
                    extra={
                        "document_id": str(doc_id),
                        "stage": stage.value,
                        "expected_version": expected_version,
                    },
                )
                return

            try:
                if stage == StageName.PROCESSING:
                    summary = await self._run_stage_1(doc)
                    updated = await self._repo.complete_stage_1(
                        document_id=doc_id,
                        expected_version=expected_version,
                        expected_hash=expected_hash,
                        claim_token=claim_token,
                        summary_text=summary,
                    )
                    if updated is None:
                        logger.info(
                            "Discarded Stage 1 result due to version/claim mismatch",
                            extra={
                                "document_id": str(doc_id),
                                "expected_version": expected_version,
                            },
                        )
                        return
                    await self._wakeup_stage_2(str(doc_id))
                    return

                # Stage 2: enriching
                tags = await self._run_stage_2(doc, expected_version, expected_hash)
                updated = await self._repo.complete_stage_2(
                    document_id=doc_id,
                    expected_version=expected_version,
                    expected_hash=expected_hash,
                    claim_token=claim_token,
                    tags=tags,
                )
                if updated is None:
                    logger.info(
                        "Discarded Stage 2 result due to version/claim mismatch",
                        extra={
                            "document_id": str(doc_id),
                            "expected_version": expected_version,
                        },
                    )
                    return

                await self._cache.set_cached_result(
                    content_hash=expected_hash,
                    summary=updated["summary_artifact"]["text"],
                    tags=tags,
                )
                await self._rate_limiter.release_slot(user_id, str(doc_id))
                return

            except SimulatedStageFailure as exc:
                last_error = exc
                logger.warning(
                    "Stage attempt failed",
                    extra={
                        "document_id": str(doc_id),
                        "stage": stage.value,
                        "attempt": attempt,
                        "max_attempts": max_attempts,
                        "error_code": exc.code,
                    },
                )
                if attempt < max_attempts:
                    backoff = self._settings.retry_base_delay_seconds * (2 ** (attempt - 1))
                    jitter = self._rng.uniform(0.0, max(0.01, backoff * 0.25))
                    await asyncio.sleep(backoff + jitter)

        # All attempts exhausted: mark stage & document failed, preserving prior progress.
        assert last_error is not None
        failed_doc = await self._repo.fail_stage(
            document_id=doc_id,
            expected_version=expected_version,
            claim_token=claim_token,
            stage=stage,
            error_code=last_error.code,
            error_message=last_error.message,
        )
        if failed_doc is not None:
            await self._rate_limiter.release_slot(user_id, str(doc_id))

    async def _run_stage_1(self, doc: dict[str, Any]) -> str:
        delay = self._rng.uniform(
            self._settings.stage_1_min_seconds,
            self._settings.stage_1_max_seconds,
        )
        if delay > 0:
            await asyncio.sleep(delay)

        if self._rng.random() < self._settings.stage_failure_rate:
            raise SimulatedStageFailure(
                code="PROCESSING_SIMULATED_FAILURE",
                message="Simulated transient failure during Stage 1 processing",
            )
        return generate_mock_summary(doc["title"], doc["content"])

    async def _run_stage_2(
        self, doc: dict[str, Any], expected_version: int, expected_hash: str
    ) -> list[str]:
        summary_art = doc.get("summary_artifact")
        if (
            not isinstance(summary_art, dict)
            or summary_art.get("content_version") != expected_version
            or summary_art.get("content_hash") != expected_hash
        ):
            raise SimulatedStageFailure(
                code="ENRICHING_MISSING_CURRENT_SUMMARY",
                message="Stage 1 summary missing or stale for current content_version",
            )

        delay = self._rng.uniform(
            self._settings.stage_2_min_seconds,
            self._settings.stage_2_max_seconds,
        )
        if delay > 0:
            await asyncio.sleep(delay)

        if self._rng.random() < self._settings.stage_failure_rate:
            raise SimulatedStageFailure(
                code="ENRICHING_SIMULATED_FAILURE",
                message="Simulated transient failure during Stage 2 enriching",
            )
        return generate_mock_tags(summary_art["text"])

    async def _wakeup_stage_2(self, document_id: str) -> None:
        if self._redis is None:
            return
        try:
            await self._redis.lpush(WORKER_WAKEUP_QUEUE_KEY, document_id)
        except RedisError as exc:
            logger.warning(
                "Redis unavailable for Stage 2 wakeup; polling fallback active",
                extra={"document_id": document_id, "error": str(exc)},
            )
