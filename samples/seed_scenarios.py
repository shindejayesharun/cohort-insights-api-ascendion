"""Seed real sample data into MongoDB & Redis by exercising every API scenario.

Usage:
    .venv/Scripts/python.exe samples/seed_scenarios.py
    # or:
    python samples/seed_scenarios.py --base-url http://localhost:8000
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import httpx

PAYLOADS_DIR = Path(__file__).parent / "payloads"


def _load_json(filename: str) -> dict:
    return json.loads((PAYLOADS_DIR / filename).read_text(encoding="utf-8"))


def _poll_until_terminal(
    client: httpx.Client, document_id: str, user_id: str, timeout_s: float = 60.0
) -> dict:
    deadline = time.monotonic() + timeout_s
    last_status = None
    while time.monotonic() < deadline:
        resp = client.get(
            f"/documents/{document_id}",
            headers={"X-User-Id": user_id},
        )
        resp.raise_for_status()
        body = resp.json()
        if body["status"] != last_status:
            last_status = body["status"]
            print(
                f"  [poll] doc={document_id} status={last_status} "
                f"v={body['content_version']} "
                f"is_result_current={body['provenance']['is_result_current']}"
            )
        if body["status"] in ("completed", "failed"):
            return body
        time.sleep(1.5)
    raise TimeoutError(f"Document {document_id} did not finish within {timeout_s}s")


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed Cohort Insights API scenarios")
    parser.add_argument("--base-url", default="http://localhost:8000")
    args = parser.parse_args()

    client = httpx.Client(base_url=args.base_url, timeout=15.0)

    print("1. Health check (GET /health)")
    health = client.get("/health")
    print("  ->", health.status_code, health.json())
    health.raise_for_status()

    print("\n2. Submit basic document for alice (POST /documents)")
    basic_payload = _load_json("01_submit_basic.json")
    r_basic = client.post("/documents", json=basic_payload)
    print("  ->", r_basic.status_code, r_basic.json())
    r_basic.raise_for_status()
    alice_doc_id = r_basic.json()["document_id"]

    print("\n3. Submit partner crosswalk document (POST /documents with client_doc_ref)")
    ref_payload = _load_json("02_submit_with_crosswalk.json")
    r_ref = client.post("/documents", json=ref_payload)
    print("  ->", r_ref.status_code, r_ref.json())
    ref_doc_id = r_ref.json()["document_id"]

    print("\n4. Replay identical client_doc_ref (idempotent 200) vs conflict (409)")
    r_replay = client.post("/documents", json=ref_payload)
    print(
        "  -> replay:",
        r_replay.status_code,
        "idempotent_replay=",
        r_replay.json()["idempotent_replay"],
    )
    r_conflict = client.post("/documents", json=_load_json("03_submit_crosswalk_conflict.json"))
    print("  -> conflict:", r_conflict.status_code, r_conflict.json())

    print("\n5. Poll alice's basic document until worker completes both stages")
    done_basic = _poll_until_terminal(client, alice_doc_id, "alice")
    print("  -> summary:", done_basic["summary"])
    print("  -> tags:", done_basic["tags"])

    print("\n6. Content-based cache hit for bob (identical content, extra whitespace)")
    dup_payload = _load_json("05_submit_cache_duplicate.json")
    r_cache = client.post("/documents", json=dup_payload)
    print("  ->", r_cache.status_code, r_cache.json())

    print("\n7. Lookup by external crosswalk ref (GET /documents/by-ref/{client_doc_ref})")
    r_by_ref = client.get(
        f"/documents/by-ref/{ref_payload['client_doc_ref']}",
        headers={"X-User-Id": "alice"},
    )
    by_ref_body = r_by_ref.json()
    print(
        "  ->",
        r_by_ref.status_code,
        "doc_id=",
        by_ref_body["document_id"],
        "status=",
        by_ref_body["status"],
    )

    print("\n8. PATCH alice's doc with optimistic concurrency (expected_version=1)")
    patch_payload = _load_json("04_patch_update_v1.json")
    r_patch = client.patch(
        f"/documents/{alice_doc_id}",
        headers={"X-User-Id": "alice"},
        json=patch_payload,
    )
    print(
        "  -> patch v1->v2:",
        r_patch.status_code,
        "status=",
        r_patch.json()["status"],
        "version=",
        r_patch.json()["content_version"],
        "summary=",
        r_patch.json()["summary"],
    )

    print("   Attempt stale PATCH with expected_version=1 again (expect 409 VERSION_CONFLICT)")
    r_stale_patch = client.patch(
        f"/documents/{alice_doc_id}",
        headers={"X-User-Id": "alice"},
        json=patch_payload,
    )
    print("  -> stale patch:", r_stale_patch.status_code, r_stale_patch.json())

    print("\n9. Ownership isolation check (bob requesting alice's doc -> expect 404)")
    r_non_owner = client.get(f"/documents/{alice_doc_id}", headers={"X-User-Id": "bob"})
    print("  -> non-owner GET:", r_non_owner.status_code, r_non_owner.json())

    print("\n10. Per-user rate limit check (max 3 active docs -> 4th returns 429)")
    rl_user = f"rate-user-{int(time.time())}"
    for i in range(1, 5):
        r_rl = client.post(
            "/documents",
            json={
                "user_id": rl_user,
                "title": f"Rate Limit Sample {i}",
                "content": f"Unique rate-limit test content payload #{i} at {time.time()}",
            },
        )
        print(f"  -> submit #{i} for {rl_user}: HTTP {r_rl.status_code} {r_rl.json()}")

    print("\n11. List alice's documents newest-first (GET /users/alice/documents)")
    r_list = client.get(
        "/users/alice/documents?page=1&page_size=5",
        headers={"X-User-Id": "alice"},
    )
    list_body = r_list.json()
    print("  -> total_items:", list_body["pagination"]["total_items"])
    for item in list_body["items"]:
        print(
            f"     - {item['document_id']} | title={item['title']!r} | "
            f"status={item['status']} | v={item['content_version']}"
        )

    print("\nDone! Real records are now in MongoDB and Redis.")
    print(f"Sample IDs -> alice_doc_id={alice_doc_id}, ref_doc_id={ref_doc_id}, rl_user={rl_user}")


if __name__ == "__main__":
    main()
