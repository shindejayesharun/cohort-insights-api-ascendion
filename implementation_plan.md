# Cohort Insights API — End-to-End Implementation & Verification Plan

This plan covers the complete architecture, improved requirements, edge-case defenses, step-by-step implementation order, and verification strategy for the **Cohort Insights API** take-home assignment (`Python 3.11+ • FastAPI • MongoDB • Redis • Docker Compose`).

---

## 1. Architecture & Stack Choices

- **Runtime & Framework**: Python 3.12 (compatible with `>=3.11`), **FastAPI**, **Pydantic v2**, **pydantic-settings**, **uvicorn**.
- **Database**: **MongoDB 7** via async driver (`pymongo` >= 4.10 `AsyncMongoClient` or `motor` >= 3.6; we will use `motor` or native `pymongo.AsyncMongoClient` — verified against Python 3.12 in Docker and local Python).
- **Cache & Coordination**: **Redis 7** via `redis.asyncio` with Lua scripts for atomic rate limiting and graceful fallback to MongoDB if Redis is unavailable.
- **Background Processing**: Dedicated `worker` module (`app/worker/runner.py`) runnable as:
  1. A standalone `worker` service in `docker-compose.yml` (with configurable concurrency, e.g., `WORKER_CONCURRENCY=4`), **and**
  2. An optional in-process lifespan task (`EMBEDDED_WORKER=true`) for seamless local execution and deterministic integration tests.
- **Packaging & Tooling**: `pyproject.toml`, `Dockerfile`, `docker-compose.yml`, `.env.example`, `pytest` + `httpx.AsyncClient`.

### Proposed Project Layout

```text
cohort-insights-api-ascendion/
├── app/
│   ├── __init__.py
│   ├── main.py                  # FastAPI app factory, lifespan, middleware, exception handlers
│   ├── config.py                # Pydantic BaseSettings (env-driven config)
│   ├── logging.py               # Structured JSON logging + request/job correlation IDs
│   ├── db/
│   │   ├── __init__.py
│   │   ├── mongo.py             # Async client, DB handle, startup index creation
│   │   └── redis.py             # Async Redis client, health check, Lua scripts, graceful degradation
│   ├── domain/
│   │   ├── __init__.py
│   │   ├── enums.py             # DocumentStatus, StageStatus, StageName
│   │   ├── hashing.py           # Deterministic content normalization + SHA-256 hashing
│   │   └── staleness.py         # Pure functions computing provenance & read-side staleness checks
│   ├── schemas/
│   │   ├── __init__.py
│   │   ├── common.py            # ErrorResponse, PaginationMeta
│   │   ├── document.py          # Request/Response Pydantic models + strict validation
│   │   └── health.py            # HealthCheckResponse
│   ├── repositories/
│   │   ├── __init__.py
│   │   └── document_repo.py     # All MongoDB CRUD, CAS updates, atomic job claiming, index-backed queries
│   ├── services/
│   │   ├── __init__.py
│   │   ├── cache_service.py     # Content-hash Redis cache (get/set + graceful fallback)
│   │   ├── rate_limit_service.py# Redis SET + Lua active-job limiter (max 3) + Mongo fallback
│   │   ├── document_service.py  # Submit, PATCH (with optimistic concurrency), Get, List, By-Ref
│   │   └── pipeline_service.py  # Stage 1 (processing) & Stage 2 (enriching) execution + retry/backoff
│   ├── api/
│   │   ├── __init__.py
│   │   ├── deps.py              # Dependency injection (caller identity, services, repo)
│   │   └── routes/
│   │       ├── __init__.py
│   │       ├── documents.py     # POST /documents, PATCH /documents/{id}, GET /documents/by-ref/{ref}, GET /documents/{id}, GET /users/{user_id}/documents
│   │       └── health.py        # GET /health
│   └── worker/
│       ├── __init__.py
│       └── runner.py            # Async worker loop (Redis wakeup + MongoDB fallback polling + lease recovery)
├── tests/
│   ├── conftest.py              # Async test fixtures, test DB/Redis cleanup, httpx.AsyncClient
│   ├── unit/
│   │   ├── test_staleness.py
│   │   ├── test_validation.py
│   │   └── test_hashing.py
│   └── integration/
│       ├── test_pipeline_lifecycle.py
│       ├── test_staleness_and_races.py
│       ├── test_crosswalk.py
│       ├── test_rate_limiting.py
│       ├── test_caching.py
│       ├── test_ownership.py
│       ├── test_redis_degradation.py
│       └── test_health.py
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
└── README.md
```

---

## 2. Core Design Decisions & Improved Requirements

### A. Caller Identity & Ownership (`X-User-Id` Header)
- **Requirement**: Only the `user_id` that submitted a document may read, patch, or list it. Non-owners must get `404 Not Found` (indistinguishable from nonexistent documents).
- **Design**:
  - Introduce an explicit `X-User-Id` header dependency (`get_caller_user_id`), validated with the same strict identifier rules as `body.user_id`.
  - `POST /documents`: Accepts `user_id` in JSON body. If `X-User-Id` header is provided and differs from `body.user_id`, return `403 Forbidden` (prevents impersonation).
  - `GET /documents/{document_id}`, `PATCH /documents/{document_id}`, `GET /documents/by-ref/{client_doc_ref}`: Require `X-User-Id`. Queries filter by BOTH `{_id / client_doc_ref, user_id: caller_user_id}` so unauthorized and missing documents both return `404 Not Found` (including malformed `ObjectId` strings, returning `404` rather than leaking format differences or throwing `500`).
  - `GET /users/{user_id}/documents`: Requires `X-User-Id`; if `X-User-Id != user_id`, returns `404 Not Found` (consistent non-disclosure).
  - Missing `X-User-Id` on protected endpoints returns `401 Unauthorized`.

### B. Schema & Staleness Design (Impossible-to-Mix Guarantee)
We eliminate stale/mixed-version reads using **three interlocking guarantees**:

1. **Monotonic Content Versioning + Content Hash on Document**:
   - `content_version`: integer starting at `1` on `POST`, atomically incremented (`$inc: {content_version: 1}`) on every `PATCH`.
   - `content_hash`: `sha256` hex of canonicalized `content`.
2. **Self-Describing Derived Artifacts + Atomic Clear on PATCH**:
   - Stage 1 writes:
     ```json
     "summary_artifact": {
       "text": "...",
       "content_version": 2,
       "content_hash": "<sha256>",
       "generated_at": "..."
     }
     ```
   - Stage 2 writes:
     ```json
     "tags_artifact": {
       "items": ["tag1", "tag2"],
       "content_version": 2,
       "content_hash": "<sha256>",
       "based_on_summary_version": 2,
       "based_on_summary_hash": "<sha256>",
       "generated_at": "..."
     }
     ```
   - `PATCH` atomically sets `content`, `content_hash`, `$inc: {content_version: 1}`, resets `status = "queued"`, resets `stages`, and clears `summary_artifact = null`, `tags_artifact = null` in a **single MongoDB document update** (single-doc operations are atomic in MongoDB).
3. **Write-Side CAS Fencing + Read-Side Provenance Verification**:
   - **Worker Write Fencing**: Every worker stage claim acquires a unique `claim_token` + `expected_version`. Stage 1 writes ONLY if `{_id, content_version: expected_version, "claim.token": token, "stages.processing.status": "running"}`. An in-flight worker from `v1` racing a `PATCH` to `v2` matches **0 documents** and is cleanly aborted.
   - **Stage 2 Provenance Gate**: Stage 2 reads `summary_artifact` and verifies `summary_artifact.content_version == doc.content_version` and `summary_artifact.content_hash == doc.content_hash` before running, then fences its write on `{_id, content_version: expected_version, "summary_artifact.content_version": expected_version, "claim.token": token}`.
   - **Read-Side Provenance Guard**: The API mapper compares `summary_artifact.(content_version, content_hash)` and `tags_artifact.(content_version, content_hash, based_on_summary_version)` against the document's `content_version` and `content_hash`. Only matching artifacts are surfaced as `summary` / `tags` and `is_result_current: true`. Mixed versions are structurally unobservable.

### C. Two-Stage Async Pipeline & Partial Progress Preservation
- **Pipeline States**: `queued -> processing -> enriching -> completed | failed`
- **Structured Stage Subdocuments**:
  ```json
  "stages": {
    "processing": { "status": "completed|pending|running|failed", "attempts": 1, "started_at": "...", "completed_at": "...", "error": null },
    "enriching":  { "status": "pending|running|completed|failed", "attempts": 0, "started_at": null, "completed_at": null, "error": null }
  }
  ```
- **Simulated Timings & Failures** (configurable via `.env` so tests run fast while prod defaults match spec!):
  - `STAGE_1_MIN_SECONDS=10.0`, `STAGE_1_MAX_SECONDS=20.0` (overridden to e.g. `0.05` in tests)
  - `STAGE_2_MIN_SECONDS=5.0`, `STAGE_2_MAX_SECONDS=15.0` (overridden to e.g. `0.05` in tests)
  - `STAGE_FAILURE_RATE=0.10` (injectable RNG / deterministic failure hook for tests)
  - `MAX_STAGE_RETRIES=2`, `RETRY_BASE_DELAY_SECONDS=0.5` (exponential backoff with jitter — Bonus Point!)
- **Partial Failure Guarantee**:
  - If `processing` succeeds and `enriching` exhausts retries, `status = "failed"`, `stages.processing.status = "completed"`, `stages.enriching.status = "failed"`, and `summary_artifact` is preserved!
  - If a failed Stage 2 job is retried/resumed, Stage 1 is skipped because `stages.processing.status == "completed"` and `summary_artifact.content_version == content_version`.
- **Lease Expiration (Crash Recovery)**:
  - Claimed jobs hold `claim.lease_expires_at = now + WORKER_LEASE_SECONDS`. If a worker crashes mid-stage, another worker can reclaim expired `running` jobs safely using the same atomic `find_one_and_update`.

### D. Crosswalk (`client_doc_ref`) Policy
- **MongoDB Index**: Partial unique index on `client_doc_ref` with `partialFilterExpression={"client_doc_ref": {"$type": "string"}}` (avoids `sparse` pitfalls with explicit `null` values and guarantees `GET /documents/by-ref/{ref}` is an `IXSCAN`).
- **Repeat Submission Semantics**:
  1. **Same `user_id` + same `client_doc_ref` + same `content_hash`**: **Idempotent replay** -> returns existing document with `200 OK` (no duplicate created, no extra rate-limit slot consumed).
  2. **Same `user_id` + same `client_doc_ref` + different `content_hash`**: **Reject with `409 Conflict`** (`CLIENT_DOC_REF_CONFLICT`), instructing caller to use `PATCH /documents/{document_id}` for intentional updates. Prevents delayed out-of-order `POST` retries from clobbering newer `PATCH` versions.
  3. **Different `user_id` + same `client_doc_ref`**: **Reject with `409 Conflict`** without exposing the existing document's ID, owner, or content.

### E. Optimistic Concurrency on `PATCH` (Bonus Point)
- `PATCH /documents/{document_id}` accepts `{ "content": "...", "expected_version": int | null }`.
- If `expected_version` is supplied and differs from MongoDB's current `content_version`, return `409 Conflict` (`VERSION_CONFLICT`) with current `content_version`.
- If `expected_version` is omitted, atomic `$inc: {content_version: 1}` still guarantees linearizable updates with no lost version increments or torn artifacts.

### F. Redis Rate Limiting & Content Caching (with Graceful Degradation)
1. **Rate Limiter (`ratelimit:active:{user_id}` Redis SET)**:
   - Stores active `document_id`s in `{queued, processing, enriching}` (max `3`).
   - Atomic Lua script checks `SISMEMBER` (already counted -> allow without double-counting, e.g., `PATCH` on an active doc) or `SCARD < 3` before `SADD` + `EXPIRE` safety TTL.
   - Released via `SREM` upon transitioning to `completed` or `failed`.
   - **Graceful Degradation**: On `RedisError`, logs warning and falls back to MongoDB `count_documents({user_id, status: {$in: [...]}})` backed by `(user_id, status)` index.
2. **Content Cache (`cache:content:{content_hash}`)**:
   - Keyed strictly by `content_hash`, never `document_id`.
   - Configurable TTL (`CONTENT_CACHE_TTL_SECONDS=86400`).
   - Populated only when Stage 2 finishes and `content_version` is verified still current.
   - Cache hits on `POST` or `PATCH` stamp `summary_artifact` & `tags_artifact` with the new `content_version` and `content_hash`, mark `status = "completed"` immediately, and release any prior active rate-limit slot if `PATCH` hit cache on an active doc.
   - **Graceful Degradation**: On `RedisError`, logs warning and treats as cache miss.

### G. MongoDB Indexes
1. `ix_user_status_created`: `(user_id: 1, status: 1, created_at: -1, _id: -1)` — supports `GET /users/{user_id}/documents` (with or without `status` filter) and rate-limit fallback count.
2. `ix_user_created`: `(user_id: 1, created_at: -1, _id: -1)` — supports unfiltered newest-first user listings cleanly.
3. `uq_client_doc_ref`: `(client_doc_ref: 1)` with `unique=True, partialFilterExpression={"client_doc_ref": {"$type": "string"}}` — supports `GET /documents/by-ref/{ref}` via `IXSCAN` and enforces uniqueness.
4. `ix_content_hash`: `(content_hash: 1)` — supports content-hash lookup/analytics.
5. `ix_worker_claim`: `(status: 1, "claim.lease_expires_at": 1, updated_at: 1)` — supports efficient worker job claiming and expired-lease recovery.

---

## 3. Step-by-Step Execution Plan

### Step 1: Project Scaffolding & Configuration
- Create `pyproject.toml` (dependencies: `fastapi`, `uvicorn[standard]`, `pydantic`, `pydantic-settings`, `motor` or `pymongo`, `redis`, `structlog` or JSON logging; dev dependencies: `pytest`, `pytest-asyncio`, `httpx`, `ruff`).
- Create `.env.example`, `.gitignore`, `app/config.py`, `app/logging.py`.
- Verify package installation in a clean virtual environment using `uv` / `python -m venv`.

### Step 2: Domain Primitives, Schemas & Validation
- Implement `app/domain/enums.py`, `app/domain/hashing.py`, and `app/domain/staleness.py`.
- Implement strict Pydantic request/response models in `app/schemas/` with custom validators (whitespace stripping, length limits, safe ID patterns, `expected_version`, pagination bounds, structured error responses).
- Write unit tests (`tests/unit/test_hashing.py`, `tests/unit/test_staleness.py`, `tests/unit/test_validation.py`) and run `pytest tests/unit`.

### Step 3: Database Layer (MongoDB + Redis + Lua Scripts)
- Implement `app/db/mongo.py` (client lifecycle, index initialization on startup, ping for health checks).
- Implement `app/db/redis.py` (async Redis client, atomic Lua scripts for `acquire_slot` and `release_slot`, `ping`, safe wrapper handling `RedisError` without swallowing silently).
- Implement `app/repositories/document_repo.py` with:
  - `insert_document` (handling `DuplicateKeyError` on `client_doc_ref`)
  - `get_by_id_for_user`
  - `get_by_ref_for_user` (plus `get_by_ref_exists` for conflict differentiation without leaking data)
  - `list_for_user` (newest first, optional `status` filter, pagination)
  - `patch_content_cas` (atomic version bump + artifact clear + optional `expected_version` check)
  - `claim_next_stage` (atomic `find_one_and_update` with lease token & expiry)
  - `complete_stage_1`, `complete_stage_2`, `fail_stage` (all fenced on `content_version` + `claim.token`)

### Step 4: Services & Two-Stage Pipeline
- Implement `app/services/rate_limit_service.py` (Redis SET + Lua + MongoDB fallback).
- Implement `app/services/cache_service.py` (content-hash keyed Redis cache + graceful degradation).
- Implement `app/services/document_service.py` (orchestrating `POST`, `PATCH`, `GET`, `LIST`, `BY-REF`, crosswalk rules, cache hit/miss, rate limit acquire/release, worker wakeup).
- Implement `app/services/pipeline_service.py` (Stage 1 summary generator, Stage 2 tag generator reading Stage 1 output, configurable simulated delays, ~10% random failure injection, retry with exponential backoff + jitter, partial progress preservation).
- Implement `app/worker/runner.py` (concurrent async worker pool listening to Redis `BLPOP` wakeup list with automatic fallback polling when Redis is unavailable).

### Step 5: FastAPI Routers, Dependency Injection & Health Endpoint
- Implement `app/api/deps.py` (`X-User-Id` caller extraction & validation, DI providers for services).
- Implement `app/api/routes/documents.py` (all 5 core endpoints, exact status codes `201`/`200`/`401`/`403`/`404`/`409`/`422`/`429`, proper route ordering so `/documents/by-ref/{client_doc_ref}` never collides).
- Implement `app/api/routes/health.py` (`GET /health` checking MongoDB and Redis connectivity & latency, returning `200` healthy, `200` degraded if only Redis is unavailable, or `503` if MongoDB is unavailable).
- Wire `app/main.py` with lifespan startup/shutdown, structured request logging middleware, and global exception handlers (no `except Exception: pass`).

### Step 6: Dockerization (`Dockerfile` & `docker-compose.yml`)
- Write multi-stage or slim `Dockerfile` (`python:3.12-slim`).
- Write `docker-compose.yml` bringing up `mongo` (with healthcheck), `redis` (with healthcheck), `api`, and `worker` with a single `docker compose up --build` command.
- Note: Check if Docker Desktop daemon is started before running `docker compose` verification; if stopped, start/verify or run local Mongo/Redis checks + alert user if Docker Desktop needs starting.

### Step 7: Comprehensive Automated Tests (`pytest` + `httpx.AsyncClient`)
- Write integration tests covering every requirement, edge case, and bonus item:
  1. End-to-end 2-stage pipeline (`queued -> processing -> enriching -> completed`).
  2. Partial failure preservation (Stage 1 succeeds, Stage 2 fails -> summary preserved, stage statuses accurate, Stage 1 not re-run).
  3. Retry with backoff on transient failures.
  4. Staleness & `PATCH` races: `PATCH` mid-flight bumps `content_version`, fences stale Stage 1/Stage 2 worker writes, never mixes versions; concurrent `PATCH`es with `expected_version` produce `409 Conflict`.
  5. Crosswalk: `by-ref` lookup + `explain()` index verification (`IXSCAN`), idempotent repeat `POST`, `409 Conflict` on different content, non-leak across users.
  6. Content-based caching: cache hit on duplicate content, cache survival across `PATCH` (no cross-content leakage).
  7. Rate limiting: max 3 active jobs across `{queued, processing, enriching}` -> `429`, release on completion, `PATCH` behavior on active vs completed docs.
  8. Ownership: `404` on other user's doc across `GET`, `PATCH`, `LIST`, `BY-REF`.
  9. Redis graceful degradation: simulated Redis failure falls back to MongoDB rate-limit check and pipeline still completes.
  10. Health check & input validation edge cases.

### Step 8: `README.md` & Final Verification
- Write a crisp, thorough `README.md` covering:
  - Setup & quickstart (`docker compose up --build`, running tests, `.env` variables, `X-User-Id` usage & curl examples).
  - Architecture & design decisions (Crosswalk policy, Ownership `404` rationale, MongoDB indexes, Redis dual concerns & graceful degradation, Worker concurrency & lease recovery).
  - **Required Section: `Schema & Staleness Design`** (formal invariant explanation + race sequence walkthrough).
  - **Required Section: `At 100×`** (300–500 words, no code, directly answering all 4 scale questions with specific index, shard-key `{user_id: 1, _id: 1}` vs `{_id: "hashed"}` vs `user_id`, Redis hot-key rate-limiter, and keyset/cursor pagination answers).
  - What we would do differently with more time.
- Run full test suite (`pytest -v`), linter (`ruff check`), and end-to-end smoke verification against Docker Compose (once Docker daemon is running) or local services, reporting exact observed results.
