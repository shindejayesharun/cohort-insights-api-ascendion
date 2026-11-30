# Cohort Insights API — Complete Per-API Scenarios, Key Changes & DB Guide

This document covers **every endpoint** and **every scenario** (all HTTP status codes, exact key/field changes in responses, curl/PowerShell commands, Swagger inputs, and direct MongoDB/Redis seeding & inspection).

---

## Quick Reference: All 6 Endpoints & Status Codes

| Endpoint | Purpose | Possible HTTP Status Codes |
|---|---|---|
| `GET /health` | MongoDB & Redis health check | `200` (`ok` / `degraded`), `503` (`unhealthy`) |
| `POST /documents` | Submit document, check crosswalk, cache & rate limit | `201`, `200` (idempotent replay), `403`, `409`, `422`, `429` |
| `GET /documents/{document_id}` | Poll pipeline stages, artifacts & provenance | `200`, `401`, `404`, `422` |
| `PATCH /documents/{document_id}` | Replace content in place, bump version & reprocess | `200`, `401`, `404`, `409`, `422`, `429` |
| `GET /documents/by-ref/{client_doc_ref}` | Indexed lookup by partner external ref | `200`, `401`, `404`, `422` |
| `GET /users/{user_id}/documents` | Paginated newest-first user listing + status filter | `200`, `401`, `404`, `422` |

> **Authentication / Ownership Rule (`X-User-Id`)**:
> `GET /documents/{id}`, `PATCH /documents/{id}`, `GET /documents/by-ref/{ref}`, and `GET /users/{user_id}/documents` require the `X-User-Id` header. Missing header → `401`; non-owner → `404` (indistinguishable from nonexistent).

---

## API 1: `GET /health`

### Scenario 1.1 — Healthy (MongoDB UP + Redis UP) → `200 OK`
```powershell
Invoke-RestMethod http://localhost:8000/health | ConvertTo-Json -Depth 5
```
**Key fields**: `status = "ok"`, `dependencies.mongodb.status = "up"`, `dependencies.redis.status = "up"`.
```json
{
  "status": "ok",
  "dependencies": {
    "mongodb": { "status": "up", "latency_ms": 1.15, "detail": null },
    "redis": { "status": "up", "latency_ms": 0.51, "detail": null }
  }
}
```

### Scenario 1.2 — Degraded (MongoDB UP + Redis DOWN) → `200 OK`
Simulate by stopping Redis (`docker compose stop redis`, then start again with `docker compose start redis`):
- **Key changes**: `status` changes from `"ok"` to `"degraded"`; `dependencies.redis.status` becomes `"down"` with `detail` error message. Rate limiting falls back to MongoDB and caching degrades to miss.

### Scenario 1.3 — Unhealthy (MongoDB DOWN) → `503 Service Unavailable`
Simulate by stopping MongoDB (`docker compose stop mongo`, then `docker compose start mongo`):
- **Key changes**: HTTP `503`, `status = "unhealthy"`, `dependencies.mongodb.status = "down"`.

---

## API 2: `POST /documents`

### Scenario 2.1 — Fresh Submission (Cache Miss, No `client_doc_ref`) → `201 Created`
Payload ([`01_submit_basic.json`](./payloads/01_submit_basic.json)):
```json
{
  "user_id": "alice",
  "title": "Q4 Enterprise Cohort Retention",
  "content": "Enterprise cohort retention climbed 14 percent in Q4 after onboarding workflow automation reduced time-to-value from 11 days to 4 days across mid-market and enterprise accounts."
}
```
**Response (`201`) — Key values**:
- `document_id`: newly generated 24-char ObjectId
- `status`: `"queued"`
- `content_version`: `1`
- `content_hash`: SHA-256 of normalized content
- `client_doc_ref`: `null`
- `cache_hit`: `false`
- `idempotent_replay`: `false`

### Scenario 2.2 — Fresh Submission with Crosswalk Ref → `201 Created`
Payload ([`02_submit_with_crosswalk.json`](./payloads/02_submit_with_crosswalk.json)) adds `"client_doc_ref": "cms-article-2026-001"`.
**Response (`201`) — Key change**: `client_doc_ref` is `"cms-article-2026-001"`; indexed in `uq_client_doc_ref`.

### Scenario 2.3 — Content-Hash Cache Hit (Same Content, New Submission) → `201 Created`
Submit [`05_submit_cache_duplicate.json`](./payloads/05_submit_cache_duplicate.json) (same content after whitespace normalization, even by `"bob"`, after Scenario 2.1 completed):
**Response (`201`) — Key changes**:
- `document_id`: **new** ObjectId (because no `client_doc_ref` deduplication was requested)
- `status`: `"completed"` immediately (skips `queued/processing/enriching` and consumes **0** rate-limit slots)
- `cache_hit`: `true`
- `idempotent_replay`: `false`

### Scenario 2.4 — Idempotent Crosswalk Replay (Same `user_id` + Same `client_doc_ref` + Same `content`) → `200 OK`
Re-POST [`02_submit_with_crosswalk.json`](./payloads/02_submit_with_crosswalk.json):
**Response (`200 OK`) — Key changes**:
- HTTP status changes from `201` to **`200`**
- `document_id`: **same** `document_id` as original submission (no duplicate created)
- `idempotent_replay`: **`true`**

### Scenario 2.5 — Crosswalk Conflict: Same `client_doc_ref` + Different `content` → `409 Conflict`
POST [`03_submit_crosswalk_conflict.json`](./payloads/03_submit_crosswalk_conflict.json) (`"client_doc_ref": "cms-article-2026-001"` with modified `"content"`):
**Response (`409`)**:
```json
{
  "error_code": "CLIENT_DOC_REF_CONFLICT",
  "message": "client_doc_ref already exists with different content; use PATCH /documents/{document_id} to update content"
}
```

### Scenario 2.6 — Crosswalk Conflict: Different `user_id` + Same `client_doc_ref` → `409 Conflict`
POST with `"user_id": "bob"` and `"client_doc_ref": "cms-article-2026-001"`:
**Response (`409`)**: `"error_code": "CLIENT_DOC_REF_CONFLICT"` without exposing `alice`'s `document_id` or content.

### Scenario 2.7 — Identity Spoofing (`X-User-Id` Header Mismatches Body `user_id`) → `403 Forbidden`
Send header `X-User-Id: bob` with body `"user_id": "alice"`:
**Response (`403`)**:
```json
{
  "error_code": "USER_IDENTITY_MISMATCH",
  "message": "X-User-Id header does not match request body user_id"
}
```

### Scenario 2.8 — Per-User Rate Limit Exceeded (4th Active Document) → `429 Too Many Requests`
When a user already has 3 documents in `{queued, processing, enriching}` and submits a 4th uncached document:
**Response (`429`) + Header `Retry-After: 10`**:
```json
{
  "error_code": "RATE_LIMIT_EXCEEDED",
  "message": "User 'charlie' has reached the limit of 3 concurrent active documents",
  "details": { "max_active_documents": 3 }
}
```
*(Note: A cache-hit `POST` or idempotent `client_doc_ref` replay does NOT trigger `429` because neither enters the active pipeline.)*

### Scenario 2.9 — Invalid Input / Validation Failures → `422 Unprocessable Entity`
All of these return `422` with `"error_code": "VALIDATION_ERROR"` (or `"INVALID_CALLER_IDENTITY"` for bad `X-User-Id`):
- Whitespace-only `"title": "   "` or `"content": "\n\t"`
- Missing required field (`user_id`, `title`, or `content`)
- `"user_id": "$ne"` or `"client_doc_ref": "../escape"` (fails safe-identifier regex)
- `"title"` > 256 chars or `"content"` > 100,000 chars
- Unknown extra JSON key (e.g. `"foo": "bar"`, rejected by `extra="forbid"`)

---

## API 3: `GET /documents/{document_id}`

Requires header `X-User-Id`.

### Scenario 3.1 — Polling `queued` (Before Worker Claims Stage 1) → `200 OK`
- `status`: `"queued"`
- `stages.processing.status`: `"pending"`, `attempts`: `0`
- `stages.enriching.status`: `"pending"`, `attempts`: `0`
- `summary`: `null`, `tags`: `null`
- `provenance.is_summary_current`: `false`, `is_tags_current`: `false`, `is_result_current`: `false`

### Scenario 3.2 — Polling `processing` (During Stage 1, 10–20s) → `200 OK`
- `status`: `"processing"`
- `stages.processing.status`: `"running"`, `attempts`: `1`, `started_at`: timestamp, `completed_at`: `null`
- `stages.enriching.status`: `"pending"`
- `summary`: `null`, `tags`: `null`, `provenance.is_result_current`: `false`

### Scenario 3.3 — Polling `enriching` (Between Stage 1 & Stage 2, 5–15s) → `200 OK`
- `status`: `"enriching"`
- `stages.processing.status`: `"completed"`, `completed_at`: timestamp
- `stages.enriching.status`: `"pending"` or `"running"`
- `summary`: populated (`"Summary of ..."`)
- `tags`: `null`
- `provenance`: `summary_version = 1`, `is_summary_current = true`, `tags_version = null`, `is_tags_current = false`, **`is_result_current = false`**

### Scenario 3.4 — Polling `completed` (Both Stages Succeeded) → `200 OK`
- `status`: `"completed"`
- `stages.processing.status`: `"completed"`, `stages.enriching.status`: `"completed"`
- `summary`: populated, `tags`: `["enterprise", "cohort", ...]`
- `provenance`: `summary_version == content_version`, `tags_version == content_version`, `is_summary_current: true`, `is_tags_current: true`, **`is_result_current: true`**

### Scenario 3.5 — Stage 1 Failure (~10% chance per attempt, after retries) → `200 OK`
- `status`: `"failed"`
- `stages.processing.status`: `"failed"`, `attempts`: `3` (1 initial + `MAX_STAGE_RETRIES=2`), `error`: `{"code": "PROCESSING_SIMULATED_FAILURE", "message": "...", "failed_at": "..."}`
- `stages.enriching.status`: `"pending"`
- `summary`: `null`, `tags`: `null`, `provenance.is_result_current`: `false`

### Scenario 3.6 — Stage 2 Failure (Partial Progress Preserved!) → `200 OK`
- `status`: `"failed"`
- `stages.processing.status`: **`"completed"`** (preserved!)
- `stages.enriching.status`: **`"failed"`**, `attempts`: `3`, `error`: `{"code": "ENRICHING_SIMULATED_FAILURE", ...}`
- `summary`: **preserved** (`provenance.is_summary_current: true`), `tags`: `null` (`provenance.is_tags_current: false`, `is_result_current: false`)

### Scenario 3.7 — Missing `X-User-Id` Header → `401 Unauthorized`
`{"error_code": "MISSING_CALLER_IDENTITY", "message": "X-User-Id header is required"}`

### Scenario 3.8 — Invalid `X-User-Id` Header Format (e.g. `"$bad"`) → `422 Unprocessable Entity`
`{"error_code": "INVALID_CALLER_IDENTITY", "message": "..."}`

### Scenario 3.9 — Non-Owner, Nonexistent ID, or Malformed `document_id` → `404 Not Found`
All three return the **exact same** `404` payload so callers cannot probe document existence:
- `X-User-Id: bob` requesting `alice`'s `document_id`
- `000000000000000000000000` (valid ObjectId, doesn't exist)
- `not-an-object-id` (malformed ID)
```json
{
  "error_code": "DOCUMENT_NOT_FOUND",
  "message": "Document '...' not found"
}
```

---

## API 4: `PATCH /documents/{document_id}`

Requires header `X-User-Id`. Payload accepts `content` (required) and `expected_version` (optional `int >= 1`).

### Scenario 4.1 — Update `completed`/`failed` Document (Cache Miss) → `200 OK`
Payload ([`04_patch_update_v1.json`](./payloads/04_patch_update_v1.json)):
```json
{
  "content": "Updated Q4 report: enterprise retention reached 92 percent...",
  "expected_version": 1
}
```
**Key changes in `200` response**:
- `content_version`: `1 → 2`
- `content_hash`: updated to SHA-256 of new content
- `status`: reset to `"queued"`
- `stages.processing.status` & `stages.enriching.status`: reset to `"pending"`, `attempts: 0`, `error: null`
- `summary`: cleared to `null`, `tags`: cleared to `null`
- `cache_hit`: `false`
- `provenance.content_version`: `2`, `summary_version`: `null`, `tags_version`: `null`, `is_result_current`: `false`

### Scenario 4.2 — Update Active Document Mid-Flight (`queued` / `processing` / `enriching`) → `200 OK`
- `content_version` increments (`V → V+1`), `status` resets to `"queued"`, old derived artifacts clear atomically.
- Any in-flight worker running `V` is fenced by `{content_version: V, claim.token}` and its stale result is discarded.
- **Rate limit key behavior**: Because the document is *already* in the user's Redis active `SET`, `PATCH` does **not** consume an extra slot (succeeds even when the user is at `3/3` active!).

### Scenario 4.3 — `PATCH` Hits Content Cache (New Content Already Cached) → `200 OK`
Update a document back to previously processed content:
- **Key changes**: `content_version` increments (`2 → 3`), `status` becomes **`"completed"`** immediately, `cache_hit: true`, `summary` & `tags` populated immediately, and `provenance.summary_version == 3`, `provenance.tags_version == 3`, `provenance.is_result_current: true`.
- If the doc was previously active, its active rate-limit slot is released immediately.

### Scenario 4.4 — Optimistic Concurrency Mismatch (`expected_version` Stale) → `409 Conflict`
Send `expected_version: 1` when document is already at version `2` (or race two concurrent `PATCH`es with `expected_version: 1`):
```json
{
  "error_code": "VERSION_CONFLICT",
  "message": "Version conflict: current version is 2",
  "details": { "current_version": 2 }
}
```

### Scenario 4.5 — `PATCH` on `completed`/`failed` Doc When User Already Has 3 Active Docs → `429 Too Many Requests`
Re-entering `{queued, processing, enriching}` with uncached content enforces the 3-active limit (`RATE_LIMIT_EXCEEDED`, `Retry-After: 10`).

### Scenario 4.6 — Auth, Ownership & Validation Errors
- Missing `X-User-Id` → `401`
- Invalid `X-User-Id` → `422`
- Non-owner / nonexistent / malformed ID → `404`
- Empty/whitespace `content`, `expected_version <= 0`, or unknown extra field → `422`

---

## API 5: `GET /documents/by-ref/{client_doc_ref}`

Requires header `X-User-Id`. Uses MongoDB partial unique index `uq_client_doc_ref` (`IXSCAN`).

### Scenario 5.1 — Found & Owned by Caller → `200 OK`
```powershell
Invoke-RestMethod "http://localhost:8000/documents/by-ref/cms-article-2026-001" `
  -Headers @{ "X-User-Id" = "alice" } | ConvertTo-Json -Depth 6
```
Returns full `DocumentResponse` (`document_id`, `status`, `stages`, `summary`, `tags`, `provenance`).

### Scenario 5.2 — Nonexistent Ref OR Owned by Another User → `404 Not Found`
`X-User-Id: bob` looking up `cms-article-2026-001` (owned by `alice`) or `unknown-ref` → `404 DOCUMENT_NOT_FOUND`.

### Scenario 5.3 — Invalid `client_doc_ref` Path Format → `422 Unprocessable Entity`
`GET /documents/by-ref/$bad` → `422 INVALID_CLIENT_DOC_REF`.

### Scenario 5.4 — Missing / Invalid `X-User-Id` → `401` / `422`
Missing header → `401 MISSING_CALLER_IDENTITY`; invalid header → `422 INVALID_CALLER_IDENTITY`.

---

## API 6: `GET /users/{user_id}/documents`

Requires header `X-User-Id`. Query params: `page` (`1..10000`, default `1`), `page_size` (`1..100`, default `20`), `status` (optional).

### Scenario 6.1 — Default Newest-First Listing → `200 OK`
```powershell
Invoke-RestMethod "http://localhost:8000/users/alice/documents" `
  -Headers @{ "X-User-Id" = "alice" } | ConvertTo-Json -Depth 6
```
Returns `items` sorted `(created_at DESC, _id DESC)` and `pagination: {page, page_size, total_items, total_pages}`.

### Scenario 6.2 — Paginated Slice (`page=2&page_size=2`) → `200 OK`
Returns items 3–4 (if any) and updated `pagination.page = 2`.

### Scenario 6.3 — Status Filter (`?status=completed` / `queued` / `processing` / `enriching` / `failed`) → `200 OK`
Filters both `items` and `pagination.total_items` / `total_pages` to only that status.

### Scenario 6.4 — Empty Result (No Docs or No Docs in That Status) → `200 OK`
`items: []`, `pagination: {"page": 1, "page_size": 20, "total_items": 0, "total_pages": 0}`.

### Scenario 6.5 — Non-Owner Listing Another User (`X-User-Id: bob` calling `/users/alice/documents`) → `404 Not Found`
Returns `404 DOCUMENT_NOT_FOUND` (does not confirm whether `alice` has documents).

### Scenario 6.6 — Missing/Invalid `X-User-Id` or Invalid Query/Path Params → `401` / `422`
- Missing `X-User-Id` → `401`
- `page=0`, `page_size=101`, `status=invalid`, or `user_id=$bad` → `422`

---

## Seeding & Inspecting Real Data in MongoDB & Redis

### 1. Run the Automated Scenario Seeder
```powershell
.venv\Scripts\python.exe samples/seed_scenarios.py
```

### 2. Inspect Live MongoDB Documents & Indexes (`mongosh`)
```powershell
# Latest 5 documents
docker compose exec -T mongo mongosh cohort_insights --quiet --eval "db.documents.find().sort({created_at: -1}).limit(5).toArray()"

# Check indexes (ix_user_status_created, ix_user_created, uq_client_doc_ref, ix_content_hash, ix_worker_claim)
docker compose exec -T mongo mongosh cohort_insights --quiet --eval "db.documents.getIndexes()"

# Verify by-ref uses IXSCAN
docker compose exec -T mongo mongosh cohort_insights --quiet --eval "db.documents.find({client_doc_ref: 'cms-article-2026-001', user_id: 'alice'}).hint('uq_client_doc_ref').explain('executionStats').executionStats.executionStages"
```

### 3. Insert a Real Document Directly into MongoDB (Worker Polling Demo)
```powershell
docker compose exec -T mongo mongosh cohort_insights --quiet --eval "
db.documents.insertOne({
  user_id: 'manual-mongo-user',
  title: 'Direct Mongo Seed',
  content: 'Inserted directly into MongoDB to verify worker polling recovery.',
  content_version: 1,
  content_hash: 'manual-seed-hash-001',
  status: 'queued',
  stages: {
    processing: { status: 'pending', attempts: 0, started_at: null, completed_at: null, error: null },
    enriching: { status: 'pending', attempts: 0, started_at: null, completed_at: null, error: null }
  },
  summary_artifact: null,
  tags_artifact: null,
  cache_hit: false,
  claim: null,
  created_at: new Date(),
  updated_at: new Date()
});
"
```
Poll after ~25s:
```powershell
Invoke-RestMethod "http://localhost:8000/users/manual-mongo-user/documents" -Headers @{ "X-User-Id" = "manual-mongo-user" } | ConvertTo-Json -Depth 6
```

### 4. Inspect Redis Cache & Active Rate-Limit Sets (`redis-cli`)
```powershell
docker compose exec -T redis redis-cli KEYS "*"
docker compose exec -T redis redis-cli --scan --pattern "cache:content:*"
docker compose exec -T redis redis-cli --scan --pattern "ratelimit:active:*"
```
