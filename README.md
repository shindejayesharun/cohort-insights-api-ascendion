# Cohort Insights API

A FastAPI + MongoDB + Redis backend service that ingests documents, runs them through a resilient two-stage async processing pipeline (`processing` → `enriching`), enforces per-user concurrency limits, caches results by content hash, maps external partner references via an indexed crosswalk, and guarantees that stale or mixed-version derived outputs are unobservable.

---

## Quick Start

### 1. Run with Docker Compose (Single Command)

```bash
docker compose up --build
```

This starts:
- **`api`** (`http://localhost:8000`, Swagger UI at `/docs`, health at `/health`)
- **`worker`** (background async worker pool with `WORKER_CONCURRENCY=4`)
- **`mongo`** (`mongodb://localhost:27017`)
- **`redis`** (`redis://localhost:6379/0`)

See [`.env.example`](.env.example) for all documented environment variables.

### 2. Local Development & Tests

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest -v
```

*(Integration tests use `httpx.AsyncClient` against MongoDB & Redis; configure `TEST_MONGODB_URI` / `TEST_REDIS_URL` if running against non-default ports.)*

---

## API Usage & Identity Model

### Ownership & `X-User-Id` Header

Only the `user_id` that submitted a document may read, update, list, or resolve it by `client_doc_ref`.
- Protected endpoints (`GET /documents/{id}`, `PATCH /documents/{id}`, `GET /documents/by-ref/{ref}`, `GET /users/{user_id}/documents`) require the `X-User-Id` header (`401` if missing).
- Requests for another user's document—or a user listing another user's path—return **`404 Not Found`**, making non-owned resources indistinguishable from nonexistent ones so callers cannot probe document or user existence. (A `403` would confirm the document ID exists; `404` avoids that information leak.)
- `POST /documents` accepts `user_id` in the JSON body; if `X-User-Id` is also supplied and mismatches, it returns `403 Forbidden`.

### Example Workflow

```bash
# 1. Submit a document
curl -X POST http://localhost:8000/documents \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user-1","title":"Q4 Cohort","content":"Retention improved 12% across enterprise cohorts.","client_doc_ref":"cms-doc-42"}'

# 2. Poll status & provenance
curl http://localhost:8000/documents/<document_id> -H "X-User-Id: user-1"

# 3. Lookup via external crosswalk reference
curl http://localhost:8000/documents/by-ref/cms-doc-42 -H "X-User-Id: user-1"

# 4. Update content in place (optional expected_version for optimistic concurrency)
curl -X PATCH http://localhost:8000/documents/<document_id> \
  -H "Content-Type: application/json" \
  -H "X-User-Id: user-1" \
  -d '{"content":"Updated cohort retention analysis for Q4.","expected_version":1}'

# 5. List user documents (newest first, optional status filter)
curl "http://localhost:8000/users/user-1/documents?page=1&page_size=20&status=completed" \
  -H "X-User-Id: user-1"

# 6. Health check
curl http://localhost:8000/health
```

---

## Key Design Decisions

### Two-Stage Async Pipeline & Partial Progress Preservation
- **State machine**: `queued → processing → enriching → completed | failed`.
- **Stage isolation**: `stages.processing` and `stages.enriching` each track `status` (`pending | running | completed | failed`), `attempts`, `started_at`, `completed_at`, and structured `error` (`code`, `message`, `failed_at`).
- **Partial failure handling**: If Stage 1 (`processing`) completes and Stage 2 (`enriching`) fails after exhausting retries (`MAX_STAGE_RETRIES` with exponential backoff + jitter), `summary_artifact` and `stages.processing.status = "completed"` remain intact while `stages.enriching.status = "failed"` and `status = "failed"`. A caller immediately sees which stage failed, and resuming Stage 2 never repeats Stage 1.
- **Worker concurrency & crash recovery**: Workers claim jobs via atomic MongoDB `find_one_and_update` using a unique `claim.token` and `claim.lease_expires_at`. Redis `LPUSH`/`BRPOP` (`queue:pipeline:wakeup`) provides instant job wakeup, while MongoDB polling acts as an automatic fallback if Redis is down.

### Crosswalk (`client_doc_ref`) Policy & Index
- **Index**: `uq_client_doc_ref` on `client_doc_ref` with `unique: true` and `partialFilterExpression: {"client_doc_ref": {"$type": "string"}}`. Using a partial filter expression rather than `sparse: true` prevents uniqueness collisions if `null` is stored explicitly and guarantees `GET /documents/by-ref/{ref}` resolves via `IXSCAN` (never `COLLSCAN`).
- **Repeat submission behavior**:
  1. **Same `user_id` + same `client_doc_ref` + same `content_hash`**: Treated as an **idempotent retry**—returns `200 OK` (`idempotent_replay: true`) with the existing document without creating duplicates or consuming a rate-limit slot.
  2. **Same `user_id` + same `client_doc_ref` + different `content_hash`**: Rejected with **`409 Conflict`**. Because partner systems may deliver retries out of order, allowing `POST` to silently overwrite could let a delayed older `POST` regress a newer `PATCH`. Intentional updates must go through `PATCH /documents/{document_id}` (with optional `expected_version`).
  3. **Different `user_id` + same `client_doc_ref`**: Rejected with **`409 Conflict`** without disclosing the owner or `document_id`.

### Redis Usage & Graceful Degradation
Redis handles two strictly separate concerns:
1. **Per-user active pipeline rate limiting (`ratelimit:active:{user_id}`)**: A Redis `SET` storing active `document_id`s in `{queued, processing, enriching}` (max 3), updated via atomic Lua scripts (`SISMEMBER` + `SCARD < 3` + `SADD`). Using a `SET` keyed by `document_id` instead of a plain `INCR`/`DECR` counter makes `PATCH` on an already-active document idempotent (no double-counting) and prevents underflow. A safety TTL (`RATE_LIMIT_KEY_TTL_SECONDS`) guards against orphaned keys.
2. **Content-based result cache (`cache:content:{sha256_content_hash}`)**: Keyed exclusively by normalized content `SHA-256` hash (never `document_id`), with TTL (`CONTENT_CACHE_TTL_SECONDS`). Cache entries are written only after Stage 2 completes on a verified current version. On `POST` or `PATCH`, a cache hit stamps derived artifacts with the document's **current** `content_version` and completes immediately without consuming an active pipeline slot.

If Redis is unavailable (`RedisError`), the service logs structured warnings and degrades gracefully:
- Rate limiting falls back to an indexed MongoDB `count_documents` query over `(user_id, status)`.
- Content caching treats lookups as misses and continues normal pipeline execution.
- Worker wakeup falls back to MongoDB polling.
- `GET /health` reports `status: "degraded"` (`200 OK`) when Redis is down and `status: "unhealthy"` (`503`) if MongoDB is down.

### MongoDB Indexes Summary
| Index Name | Key & Options | Purpose |
|---|---|---|
| `ix_user_status_created` | `(user_id: 1, status: 1, created_at: -1, _id: -1)` | Filtered user listings & rate-limit Mongo fallback |
| `ix_user_created` | `(user_id: 1, created_at: -1, _id: -1)` | Unfiltered newest-first user listings |
| `uq_client_doc_ref` | `(client_doc_ref: 1)`, `unique`, partial `$type: "string"` | `GET /documents/by-ref/{ref}` (`IXSCAN`) & uniqueness |
| `ix_content_hash` | `(content_hash: 1)` | Content hash lookups |
| `ix_worker_claim` | `(status: 1, claim.lease_expires_at: 1, updated_at: 1)` | Atomic worker job claiming & expired lease recovery |

---

## Schema & Staleness Design

To make mismatched `summary` / `tags` / `content` versions **impossible to observe** (not merely unlikely), our schema and mutation protocol enforce three interlocking invariants:

1. **Monotonic Content Identity**: Every document carries an integer `content_version` (starting at `1`) and `content_hash` (`SHA-256` of normalized `content`).
2. **Self-Describing Derived Artifacts & Single-Document Atomic Reset**:
   - `summary_artifact` embeds `{text, content_version, content_hash, generated_at}`.
   - `tags_artifact` embeds `{items, content_version, content_hash, based_on_summary_version, based_on_summary_hash, generated_at}`.
   - On `PATCH /documents/{id}`, a single atomic MongoDB `find_one_and_update` aggregation-pipeline update simultaneously replaces `content` and `content_hash`, increments `content_version` (`$add: ["$content_version", 1]`), resets `status = "queued"`, resets `stages`, and clears `summary_artifact = null` and `tags_artifact = null` (or, on cache hit, stamps both artifacts with the exact `$add` version expression in that same atomic write). Because single-document writes in MongoDB are atomic, a reader can never observe new `content_version` alongside old artifacts.
3. **Write-Side CAS Fencing & Read-Side Provenance Verification**:
   - **Stage 1 fencing**: When a worker claims Stage 1 for version `V`, its completion write filters on `{_id, content_version: V, content_hash: H, claim.token: T, "stages.processing.status": "running"}`. If a `PATCH` bumped `content_version` to `V+1` mid-flight, the filter matches **0 documents** and the stale Stage 1 output is discarded.
   - **Stage 2 provenance gate & fencing**: Stage 2 refuses to run unless `summary_artifact.content_version == doc.content_version` and `summary_artifact.content_hash == doc.content_hash`, and its completion filter checks `{_id, content_version: V, content_hash: H, "summary_artifact.content_version": V, "summary_artifact.content_hash": H, claim.token: T}`. Thus, Stage 2 can never attach `V` tags to a `V+1` summary or vice versa.
   - **Read-side verification (`evaluate_artifact_provenance`)**: Every API response validates `summary_artifact.(content_version, content_hash)` and `tags_artifact.(content_version, content_hash, based_on_summary_version, based_on_summary_hash)` against the document's `content_version` and `content_hash`, surfacing explicit `provenance` fields (`summary_version`, `tags_version`, `is_summary_current`, `is_tags_current`, `is_result_current`) and suppressing any non-matching artifact.

Because MongoDB guarantees single-document snapshot isolation on reads and atomicity on single-document CAS updates, there is no interleaving of `PATCH`, Stage 1 workers, Stage 2 workers, cache hits, or `GET` polls where a reader can observe stale outputs marked current or a cross-version mix of summary and tags.

---

## At 100×

At one hundred times current load, a single power user holding 500,000 documents turns our user-scoped indexes into a bottleneck. Leading with user_id in the compound status and listing indexes loses selectivity for that tenant: their index entries span tens of megabytes of B-tree leaf pages, increasing tree traversal depth, evicting smaller tenants from WiredTiger cache, and creating hot leaf-page write amplification because every document transitions through four status updates across its pipeline lifecycle. Exact total counts for pagination also degrade from instant metadata lookups into large index-range scans.

Sharding horizontally by user_id alone would make this failure mode worse: all 500,000 documents and every write for that hot tenant would route to a single shard, creating an indivisible jumbo chunk and severe shard imbalance. Conversely, hashing the document identifier distributes writes uniformly but forces every user listing query to scatter-gather across all shards. A compound shard key combining user_id followed by the monotonic document identifier resolves both problems: normal tenants remain colocated on a single shard for targeted listings, while the high-cardinality suffix lets MongoDB split the 500,000-document tenant into balanced chunks across multiple shards, bounding read fan-out only to shards holding that user's ranges.

At one hundred times submit QPS, our Redis active-job set and Lua script remain atomic and compact, yet a bursty mega-tenant hammers a single Redis Cluster hash slot on every submission, completion, and patch. Single-threaded shard CPU on that hot key plus cross-node network roundtrips become the primary throughput ceiling. To scale, I would add a two-tier admission design: a lightweight local token bucket or short-lived negative cache on each API instance to reject obvious over-limit bursts before hitting Redis, paired with partitioning queue admission through a message broker's per-consumer concurrency limits or sharded Redis lease buckets that synchronize periodically rather than executing global set-cardinality Lua scripts on every request.

Finally, skip-and-limit pagination does not survive 500,000 documents per user. MongoDB must scan and discard skipped index keys linearly, making deep page requests prohibitively slow while concurrent inserts shift page offsets and cause duplicate or missed records. I would replace offset pagination with keyset cursor pagination anchored on the trailing creation timestamp and document identifier pair encoded as an opaque cursor token, enabling constant-time indexed seeks at arbitrary depth and replacing expensive exact total counts with a fetch-one-extra next-page indicator.

---

## What I Would Do Differently With More Time

- **Dedicated Message Broker**: Replace the Redis wakeup list + MongoDB polling hybrid with RabbitMQ or Kafka/SQS with native dead-letter queues, visibility timeouts, and backpressure.
- **Cursor Pagination & Event History**: Implement keyset pagination for `/users/{user_id}/documents` and an immutable `document_events` audit log for state transitions.
- **Observability**: Add OpenTelemetry tracing across API → Redis → Worker → MongoDB and Prometheus metrics (queue depth, stage latency histograms, cache hit ratio, CAS abort counter).
- **Real Auth & Quotas**: Replace `X-User-Id` simulation with JWT/OAuth2 validation and per-tier configurable rate limits.
