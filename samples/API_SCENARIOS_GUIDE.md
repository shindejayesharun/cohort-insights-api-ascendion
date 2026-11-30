# Cohort Insights API — Scenarios, Sample Payloads & Database Guide

This guide gives you ready-to-use JSON payloads, exact `http://localhost:8000/docs` (Swagger) and PowerShell examples for **every endpoint and edge case**, plus commands to seed and inspect real data directly in **MongoDB** and **Redis**.

---

## 1. One-Command Sample Seeder (Populates Real Data in MongoDB & Redis)

With `docker compose up -d` running, execute:

```powershell
.venv\Scripts\python.exe samples/seed_scenarios.py
```

This script walks through all scenarios against the live `http://localhost:8000` API and leaves real documents, Stage-1 summaries, Stage-2 keyword tags, Redis content-cache entries, and Redis active-slot rate-limit keys in your databases.

Reusable JSON files for Swagger (`/docs`) or scripts live in [`samples/payloads/`](./payloads/):
- [`01_submit_basic.json`](./payloads/01_submit_basic.json) — Basic document submission
- [`02_submit_with_crosswalk.json`](./payloads/02_submit_with_crosswalk.json) — Submission with `client_doc_ref`
- [`03_submit_crosswalk_conflict.json`](./payloads/03_submit_crosswalk_conflict.json) — Conflicting `POST` with same `client_doc_ref`
- [`04_patch_update_v1.json`](./payloads/04_patch_update_v1.json) — `PATCH` content update with optimistic concurrency (`expected_version: 1`)
- [`05_submit_cache_duplicate.json`](./payloads/05_submit_cache_duplicate.json) — Normalized-whitespace duplicate triggering content cache hit

---

## 2. Scenario-by-Scenario API Guide

> **Note on Ownership Header:**
> Every endpoint except `POST /documents` and `GET /health` requires the `X-User-Id` header. In Swagger (`http://localhost:8000/docs`), fill in the `X-User-Id` header field for each request.

---

### Scenario A — Health Check (`GET /health`)

- **Purpose**: Checks MongoDB and Redis connectivity and reports per-dependency latency.
- **Expected Outcomes**:
  - **Both up**: `200 OK`, `"status": "ok"`
  - **Redis stopped (`docker compose stop redis`)**: `200 OK`, `"status": "degraded"` (rate limiting falls back to MongoDB, cache degrades to miss)
  - **MongoDB stopped (`docker compose stop mongo`)**: `503 Service Unavailable`, `"status": "unhealthy"`

```powershell
Invoke-RestMethod http://localhost:8000/health | ConvertTo-Json -Depth 5
```

---

### Scenario B — Submit Document & Input Validation (`POST /documents`)

1. **Happy Path (`201 Created`)** — Paste [`01_submit_basic.json`](./payloads/01_submit_basic.json):
   ```powershell
   $doc = Invoke-RestMethod -Method Post http://localhost:8000/documents `
     -ContentType "application/json" `
     -InFile samples/payloads/01_submit_basic.json
   $doc | ConvertTo-Json
   ```
   Returns `document_id`, `status: "queued"`, `content_version: 1`, `content_hash`, `cache_hit: false`.

2. **Validation Errors (`422 Unprocessable Entity`)**:
   - Whitespace-only `title` or `content` (`"   "`)
   - Unsafe `user_id` or `client_doc_ref` (e.g. `"$ne"` or `"../bad"`)
   - Extra unknown JSON keys (`extra="forbid"`)

3. **Identity Mismatch (`403 Forbidden`)**:
   - Sending `X-User-Id: bob` while JSON body has `"user_id": "alice"`.

---

### Scenario C — Poll Two-Stage Async Pipeline (`GET /documents/{document_id}`)

Background worker timing (default `.env.example`):
- **Stage 1 (`processing`)**: `10–20s` simulated, ~10% random failure chance → writes `summary_artifact`.
- **Stage 2 (`enriching`)**: `5–15s` simulated, ~10% random failure chance → reads Stage 1 summary and writes `tags_artifact`.
- Automatic retries with exponential backoff (`MAX_STAGE_RETRIES=2`) before transitioning to `failed`.

```powershell
$id = $doc.document_id
Invoke-RestMethod "http://localhost:8000/documents/$id" `
  -Headers @{ "X-User-Id" = "alice" } | ConvertTo-Json -Depth 6
```

**What to observe at each stage**:
- **`queued`**: `summary: null`, `tags: null`, `provenance.is_result_current: false`.
- **`enriching`** (between Stage 1 & Stage 2): `stages.processing.status == "completed"`, `stages.enriching.status == "pending"` or `"running"`, `summary` is populated (`provenance.is_summary_current: true`), `tags` is `null` (`provenance.is_tags_current: false`).
- **`completed`**: Both stages `"completed"`, `summary` & `tags` populated, `provenance.summary_version == content_version`, `provenance.tags_version == content_version`, `provenance.is_result_current: true`.
- **`failed` (after Stage 1 succeeded & Stage 2 failed)**: `stages.processing.status == "completed"`, `stages.enriching.status == "failed"` with `stages.enriching.error`, and Stage 1 `summary` is preserved (`is_summary_current: true`).

---

### Scenario D — Update Content In Place & Staleness Defense (`PATCH /documents/{document_id}`)

1. **Normal Update (`200 OK`)** — Paste [`04_patch_update_v1.json`](./payloads/04_patch_update_v1.json):
   ```powershell
   Invoke-RestMethod -Method Patch "http://localhost:8000/documents/$id" `
     -Headers @{ "X-User-Id" = "alice" } `
     -ContentType "application/json" `
     -InFile samples/payloads/04_patch_update_v1.json | ConvertTo-Json -Depth 6
   ```
   - `content_version` increments atomically (`1 → 2`).
   - `status` resets to `queued`; `summary` and `tags` reset to `null`; `provenance.is_result_current` is `false`.
   - Even if a Stage-1/Stage-2 worker was mid-flight on `v1`, its write is fenced on `content_version: 1` and discarded.

2. **Optimistic Concurrency Conflict (`409 VERSION_CONFLICT`)**:
   - Re-sending `expected_version: 1` after the document is already at `v2` returns `409` with `details.current_version: 2`.

---

### Scenario E — Partner Crosswalk (`POST` + `GET /documents/by-ref/{client_doc_ref}`)

1. **Create with External Reference (`201 Created`)** — [`02_submit_with_crosswalk.json`](./payloads/02_submit_with_crosswalk.json):
   ```powershell
   Invoke-RestMethod -Method Post http://localhost:8000/documents `
     -ContentType "application/json" `
     -InFile samples/payloads/02_submit_with_crosswalk.json | ConvertTo-Json
   ```
2. **Idempotent Retry (`200 OK`)**: Re-submit the exact same payload → returns the existing `document_id` with `"idempotent_replay": true`.
3. **Conflicting Re-submission (`409 CLIENT_DOC_REF_CONFLICT`)**: Submit [`03_submit_crosswalk_conflict.json`](./payloads/03_submit_crosswalk_conflict.json) (same `client_doc_ref`, different `content`) → rejected with `409` so out-of-order retries cannot overwrite newer versions.
4. **Indexed Lookup (`GET /documents/by-ref/cms-article-2026-001`)**:
   ```powershell
   Invoke-RestMethod "http://localhost:8000/documents/by-ref/cms-article-2026-001" `
     -Headers @{ "X-User-Id" = "alice" } | ConvertTo-Json -Depth 6
   ```

---

### Scenario F — Content-Based Caching (`POST` & `PATCH`)

Once [`01_submit_basic.json`](./payloads/01_submit_basic.json) finishes (`status == "completed"`), submit [`05_submit_cache_duplicate.json`](./payloads/05_submit_cache_duplicate.json) (owned by `bob`, with extra leading/trailing spaces):
```powershell
Invoke-RestMethod -Method Post http://localhost:8000/documents `
  -ContentType "application/json" `
  -InFile samples/payloads/05_submit_cache_duplicate.json | ConvertTo-Json
```
- Returns `201 Created` immediately with `status: "completed"` and `cache_hit: true` (keyed by normalized `SHA-256` content hash, not `document_id`).
- If you `PATCH` a document to new content, it never serves the old content's cache; if you `PATCH` it back to cached content, it hits the new content's cache and stamps the bumped `content_version`.

---

### Scenario G — Per-User Rate Limiting (`429 Too Many Requests`)

Submit 4 unique documents quickly for the same user (`charlie`):
```powershell
1..4 | ForEach-Object {
  try {
    $res = Invoke-RestMethod -Method Post http://localhost:8000/documents `
      -ContentType "application/json" `
      -Body "{`"user_id`":`"charlie`",`"title`":`"Doc $_`",`"content`":`"Unique content payload $_ $(Get-Date -Format o)`"}"
    Write-Host "Submit $_ -> 201:" $res.document_id
  } catch {
    Write-Host "Submit $_ ->" $_.Exception.Response.StatusCode.value__
  }
}
```
- Submissions `1..3` succeed (`201`); submission `4` returns **`429 Too Many Requests`** (`Retry-After: 10`).
- Once any of `charlie`'s 3 active docs reaches `completed` or `failed`, the Redis slot is released and a new submission succeeds.

---

### Scenario H — Ownership Scoping & Paginated Listing (`GET /users/{user_id}/documents`)

```powershell
# Owner sees newest-first paginated results
Invoke-RestMethod "http://localhost:8000/users/alice/documents?page=1&page_size=10&status=completed" `
  -Headers @{ "X-User-Id" = "alice" } | ConvertTo-Json -Depth 6

# Non-owner ("bob") receives 404 on GET, PATCH, by-ref, and list
Invoke-RestMethod "http://localhost:8000/documents/$id" -Headers @{ "X-User-Id" = "bob" }
```

---

## 3. How to Add & Inspect Real Data Directly in MongoDB and Redis

### Inspecting Live MongoDB Documents & Indexes (`mongosh`)

```powershell
# List all documents (pretty-printed)
docker compose exec mongo mongosh cohort_insights --quiet --eval "db.documents.find().sort({created_at: -1}).limit(5).toArray()"

# Verify indexes on documents collection
docker compose exec mongo mongosh cohort_insights --quiet --eval "db.documents.getIndexes()"

# Confirm by-ref query uses IXSCAN (not COLLSCAN)
docker compose exec mongo mongosh cohort_insights --quiet --eval "db.documents.find({client_doc_ref: 'cms-article-2026-001', user_id: 'alice'}).hint('uq_client_doc_ref').explain('executionStats').executionStats.executionStages"
```

### Inserting a Real Document Directly in MongoDB (for Worker Pickup)

If you want to insert a document straight into MongoDB and watch the `worker` container pick it up automatically via its polling fallback:

```powershell
docker compose exec mongo mongosh cohort_insights --quiet --eval "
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
Then check via API (`X-User-Id: manual-mongo-user`) after ~25 seconds:
```powershell
Invoke-RestMethod "http://localhost:8000/users/manual-mongo-user/documents" `
  -Headers @{ "X-User-Id" = "manual-mongo-user" } | ConvertTo-Json -Depth 6
```

### Inspecting Redis Cache & Rate-Limit Keys (`redis-cli`)

```powershell
# List all keys (content cache + active rate-limit sets)
docker compose exec redis redis-cli KEYS "*"

# Inspect a content cache entry & its remaining TTL
docker compose exec redis redis-cli --scan --pattern "cache:content:*"
# Replace <key> with one printed above:
# docker compose exec redis redis-cli GET "cache:content:<hash>"
# docker compose exec redis redis-cli TTL "cache:content:<hash>"

# Inspect active rate-limit set for a user
docker compose exec redis redis-cli SMEMBERS "ratelimit:active:charlie"
```
