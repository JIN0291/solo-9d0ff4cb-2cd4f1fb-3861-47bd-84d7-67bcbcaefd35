#!/usr/bin/env python3
"""End-to-end leadership-switch walkthrough against a running replica.

Covers, over plain HTTP (the same calls available interactively at /docs):

1. a normal two-phase switch: prepare while the old primary keeps committing,
   then commit -> shared prefix kept, divergent tail replaced, term bumped,
   new tail numbered contiguously and later writes continuing after it;
2. a late commit from the old term being rejected with 409 (stale_term),
   including the rule that omitting the term is equivalent to term 0;
3. a preparation whose replay watermark has already crossed the common seq:
   the commit returns 409 (watermark_past_common) and nothing changes.

Uses only the standard library.  Start the stack first:

    docker compose up --build -d        # or: uvicorn app.main:app --port 8000
    python scripts/demo_failover.py     # BASE_URL overrides the default target
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
POINT = "cold-1"


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as exc:
        payload = exc.read()
        return exc.code, json.loads(payload) if payload else {}


def step(line: str) -> None:
    print(f"\n== {line}")


def check(cond: bool, line: str) -> None:
    print(f"   [{'ok' if cond else 'FAIL'}] {line}")
    if not cond:
        raise SystemExit(f"assertion failed: {line}")


def insert(reading_id: int, value: float) -> dict:
    return {"op": "insert", "id": reading_id, "point": POINT, "value": value}


def delete(reading_id: int) -> dict:
    return {"op": "delete", "id": reading_id}


def ingest(term: int, *ops: dict) -> dict:
    status, payload = call("POST", "/ingest", {"term": term, "ops": list(ops)})
    assert status == 200, (status, payload)
    return payload


def replay() -> dict:
    status, payload = call("POST", "/replay", {})
    assert status == 200, (status, payload)
    return payload


def prepare(term: int, common_seq: int, new_ops: list[dict]) -> dict:
    status, payload = call(
        "POST",
        "/leadership/prepare",
        {"term": term, "common_seq": common_seq, "new_ops": new_ops},
    )
    assert status == 200, (status, payload)
    return payload


def commit(term: int) -> tuple[int, dict]:
    return call("POST", "/leadership/commit", {"term": term})


def point_ids() -> list[int]:
    status, payload = call("GET", f"/points/{POINT}/readings?limit=100")
    assert status == 200, payload
    return [i["id"] for i in payload["items"]]


def main() -> int:
    status, health = call("GET", "/health")
    assert status == 200 and health.get("status") == "ok", health
    _, state = call("GET", "/state")
    if state["term"] != 0 or state["applied_seq"] != 0 or state["exports"]:
        print(
            "\nThis replica already has history; the walkthrough uses fixed ids and a "
            "fresh replica at term 0. Run `docker compose down -v` and start again.",
            file=sys.stderr,
            flush=True,
        )
        return 2
    print(f"replica healthy at {BASE}")

    # ------------------------------------------------------------ 1. normal switch
    step("old primary (term 0): commit readings 1..3, replay to watermark 3")
    assert ingest(0, *[insert(i, -18.0 - i) for i in (1, 2, 3)])["seqs"] == [1, 2, 3]
    replay()
    check(call("GET", "/state")[1]["applied_seq"] == 3, "watermark at seq 3")

    step("old primary keeps committing divergent seqs 4..5 (left pending, not replayed)")
    ingest(0, insert(4, 99.0), insert(5, 5.0))
    check(call("GET", "/state")[1]["pending_ops"] == 2, "two divergent commits pending")

    step("prepare switch: current term 0, last shared seq 3, new primary tail [insert 30, delete 1]")
    prepared = prepare(0, 3, [insert(30, -21.0), delete(1)])
    check(prepared["staged"] is True and prepared["new_ops"] == 2, "proposal staged")
    mid = call("GET", "/state")[1]
    check(mid["term"] == 0 and mid["applied_seq"] == 3, "term and watermark unchanged while prepared")
    check(mid["pending_switch"]["common_seq"] == 3, "/state shows the pending switch")
    check(point_ids() == [1, 2, 3], "visible readings untouched during preparation")

    step("old-primary commits are still accepted and replayed during preparation")
    ingest(0, insert(8, 8.0))  # accepted at term 0; stays pending past the common seq
    check(call("GET", "/state")[1]["pending_ops"] == 3, "old-primary ingest still lands in the log")

    step("commit the switch")
    status, result = commit(0)
    check(status == 200, f"commit accepted (HTTP {status})")
    print("   response:", json.dumps(result, ensure_ascii=False))
    check(result["term"] == 1 and result["previous_term"] == 0, "term bumped 0 -> 1")
    check(result["new_seqs"] == [4, 5], "new tail renumbered 4..5 after common seq 3")
    check(result["replaced_ops"] == 3, "divergent old seqs 4,5 and prepared-period 8 replaced")
    switched = call("GET", "/state")[1]
    check(switched["term"] == 1 and switched["applied_seq"] == 3, "readings/watermark preserved")
    check(switched["pending_switch"] is None, "staged proposal consumed")
    check(point_ids() == [1, 2, 3], "point view still shows only the shared-prefix state")

    step("new primary (term 1) writes continue numbering after the tail, then replay catches up")
    accepted = ingest(1, insert(6, -26.0))
    check(accepted["seqs"] == [6], "new write takes seq 6 (continues after the new tail)")
    replay()
    check(point_ids() == [2, 3, 6, 30], "after replay: 1 deleted, 30 and 6 applied (id order)")

    # ------------------------------------------------- 2. late old-term commit
    step("late commit from the old term 0 is rejected; omitting term means term 0")
    status, payload = call("POST", "/ingest", {"term": 0, "ops": [insert(9, 9.0)]})
    check(status == 409 and payload["detail"]["error"] == "stale_term", f"explicit term 0 -> 409 ({status})")
    print("   detail:", json.dumps(payload["detail"], ensure_ascii=False))
    status, payload = call("POST", "/ingest", {"ops": [insert(9, 9.0)]})
    check(status == 409 and payload["detail"]["error"] == "stale_term", "missing term defaults to 0 -> 409")
    before = call("GET", "/state")[1]
    status, payload = call("POST", "/ingest", {"term": 5, "ops": [insert(9, 9.0)]})
    check(status == 409 and payload["detail"]["error"] == "stale_term", "any non-current term 5 -> 409")
    check(call("GET", "/state")[1] == before, "rejected ingest leaves state unchanged")

    # ----------------------------------- 3. watermark already past common seq
    step("prepare another switch with common_seq 4 while the watermark is already 6")
    prepare(1, 4, [insert(40, -40.0)])
    status, payload = commit(1)
    check(status == 409, f"commit conflicts (HTTP {status})")
    print("   detail:", json.dumps(payload["detail"], ensure_ascii=False))
    check(payload["detail"]["error"] == "watermark_past_common", "error code watermark_past_common")
    after = call("GET", "/state")[1]
    check(after["term"] == 1 and after["applied_seq"] == 6, "term and watermark unchanged after conflict")
    check(point_ids() == [2, 3, 6, 30], "readings unchanged after conflict")

    step("a corrected proposal (common_seq at the watermark) switches cleanly again")
    prepare(1, 6, [])  # empty new log is allowed
    status, result = commit(1)
    check(status == 200 and result["term"] == 2, f"second switch bumps term to 2 (HTTP {status})")
    check(result["new_ops"] == 0 and result["next_seq"] == 7, "empty tail, next seq still continuous")
    check(ingest(2, insert(7, -27.0))["seqs"] == [7], "post-switch ingest takes seq 7")

    step("final /state")
    print(json.dumps(call("GET", "/state")[1], ensure_ascii=False, indent=2))
    print("\nAll failover checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
