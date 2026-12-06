"""Offline verification of manifest-version hand-over (one command).

Drives the service layer directly (no HTTP / no subprocesses) against
*both* storage backends and a fake clock, so the exact hand-over rules
are proven deterministically in a few seconds:

* same-source re-run resumes and only uploads the missing chunks;
* a lease hand-over keeps the accepted prefix, the old claim's late
  upload and completion are refused, the new owner finishes;
* a revised manifest (same length, new shard identities) rolls the
  staged prefix back — nothing from the old version is ever dispatched;
* a shortened manifest cannot complete on the stale prefix: the batch
  stays ``planning`` (shards unclaimable) until the whole new manifest
  is accepted, then dispatch matches it shard by shard;
* an empty manifest overrides a stale prefix and completes at once;
* after a restart the accepted prefix, its version digest and receipts
  survive, and a fresh planner continues the hand-over.

Usage::

    python3 tests/verify_manifest_versions.py
"""

from __future__ import annotations

import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from bq.errors import Conflict, LeaseLost  # noqa: E402
from bq.file_store import FileDriver  # noqa: E402
from bq.service import QueueService  # noqa: E402
from bq.sqlite_store import SQLiteDriver  # noqa: E402
from bq.storage import manifest_source  # noqa: E402


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def shards(batch: str, version: str, n: int, start: int = 0) -> list[dict]:
    return [
        {
            "shard_id": f"{batch}-{version}-s{i:04d}",
            "file": f"{version}-{i:04d}.bin",
            "size": 100 + i,
            "checksum": f"{version}-{i}-hash",
        }
        for i in range(start, start + n)
    ]


def check(label: str, condition: bool, hits: list[str]) -> None:
    print(f"    {'ok  ' if condition else 'FAIL'} {label}")
    if not condition:
        hits.append(label)


def run_backend(name: str, make_driver, hits: list[str]) -> None:
    print(f"\n[{name}]")
    scenarios = (
        ("same-source resume", _resume_same_source),
        ("revision", _revised_manifest),
        ("shortening", _shortened_manifest),
        ("empty manifest", _empty_manifest),
        ("restart hand-over", _restart_handover),
    )
    for index, (title, scenario) in enumerate(scenarios):
        clock = Clock()
        # a fresh store per scenario: no leftover tasks may cross scenarios
        svc = QueueService(make_driver(index), capacity=2, lease_seconds=5.0,
                           clock=clock)
        try:
            scenario(svc, clock, hits)
        finally:
            svc.close()


def _resume_same_source(svc: QueueService, clock: Clock, hits: list[str]) -> None:
    svc.create_batch("resume")
    items = shards("resume", "v1", 10)
    src = manifest_source(items)
    first = svc.claim_task("A", kind="plan")
    svc.add_manifest_chunk(
        "resume", first["claim_token"],
        {"start_seq": 0, "shards": items[:4], "source": src},
    )
    # identical re-delivery is idempotent (this is the "already accepted" case)
    again = svc.add_manifest_chunk(
        "resume", first["claim_token"],
        {"start_seq": 0, "shards": items[:4], "source": src},
    )
    check("identical re-delivery keeps the accepted prefix",
          again["next_seq"] == 4, hits)
    # same source after hand-over resumes from the prefix, missing tail only
    clock.advance(5.1)
    second = svc.claim_task("B", kind="plan")
    check("hand-over keeps the accepted prefix and version digest",
          svc.manifest_progress("resume")["next_seq"] == 4
          and svc.manifest_progress("resume")["source"] == src, hits)
    for start in range(4, 10, 3):
        svc.add_manifest_chunk(
            "resume", second["claim_token"],
            {"start_seq": start, "shards": items[start:start + 3], "source": src},
        )
    # late upload / late completion from the superseded claim are refused
    try:
        svc.add_manifest_chunk(
            "resume", first["claim_token"],
            {"start_seq": 0, "shards": items[:4], "source": src},
        )
        late_chunk = False
    except LeaseLost:
        late_chunk = True
    check("late chunk upload from the old claim is rejected", late_chunk, hits)
    try:
        svc.complete_manifest("resume", first["claim_token"], source=src)
        late_complete = False
    except LeaseLost:
        late_complete = True
    check("late completion from the old claim is rejected", late_complete, hits)
    batch = svc.complete_manifest("resume", second["claim_token"], source=src)
    check("same-source hand-over accepts the 10-shard manifest",
          batch["state"] == "validating" and batch["total_shards"] == 10, hits)


def _revised_manifest(svc: QueueService, clock: Clock, hits: list[str]) -> None:
    svc.create_batch("rev")
    v1 = shards("rev", "v1", 6)
    v2 = shards("rev", "v2", 6)
    token = svc.claim_task("A", kind="plan")["claim_token"]
    svc.add_manifest_chunk(
        "rev", token, {"start_seq": 0, "shards": v1[:3],
                       "source": manifest_source(v1)},
    )
    # staging happens while the batch is still planning: claim must refuse
    check("old-version shards are not claimable while planning",
          svc.claim_task("v", kind="shard") is None, hits)
    svc.add_manifest_chunk(
        "rev", token, {"start_seq": 0, "shards": v2[:3],
                       "source": manifest_source(v2)},
    )
    svc.add_manifest_chunk(
        "rev", token, {"start_seq": 3, "shards": v2[3:],
                       "source": manifest_source(v2)},
    )
    batch = svc.complete_manifest("rev", token, source=manifest_source(v2))
    page = svc.list_shards("rev", 0, 100)
    check("revised version dispatches only the new shards, in order",
          batch["total_shards"] == 6
          and [s["payload"]["shard_id"] for s in page["shards"]]
          == [s["shard_id"] for s in v2], hits)
    check("revised version digest is what the server remembers",
          svc.manifest_progress("rev")["source"] == manifest_source(v2), hits)


def _shortened_manifest(svc: QueueService, clock: Clock, hits: list[str]) -> None:
    svc.create_batch("short")
    long_v = shards("short", "v1", 9)
    short_v = shards("short", "v2", 3)
    token = svc.claim_task("A", kind="plan")["claim_token"]
    svc.add_manifest_chunk(
        "short", token, {"start_seq": 0, "shards": long_v[:7],
                         "source": manifest_source(long_v)},
    )
    try:
        svc.complete_manifest("short", token, source=manifest_source(short_v))
        completed_on_stale = True
    except Conflict:
        completed_on_stale = False
    check("shortened manifest cannot complete on the stale prefix",
          not completed_on_stale
          and svc.get_batch("short")["state"] == "planning", hits)
    check("shards stay unclaimable until the new manifest is accepted",
          svc.claim_task("v", kind="shard") is None, hits)
    svc.add_manifest_chunk(
        "short", token, {"start_seq": 0, "shards": short_v,
                         "source": manifest_source(short_v)},
    )
    try:
        svc.complete_manifest("short", token,
                              source=manifest_source(short_v),
                              declared_count=len(long_v))
        over_declared = True
    except Conflict:
        over_declared = False
    check("completion refuses more shards than the claimant actually read",
          not over_declared, hits)
    batch = svc.complete_manifest("short", token,
                                  source=manifest_source(short_v),
                                  declared_count=len(short_v))
    page = svc.list_shards("short", 0, 100)
    check("shortened manifest dispatches exactly 3 shards in order",
          batch["state"] == "validating" and batch["total_shards"] == 3
          and [s["payload"]["shard_id"] for s in page["shards"]]
          == [s["shard_id"] for s in short_v], hits)
    while True:
        t = svc.claim_task("v", kind="shard")
        if t is None:
            break
        svc.submit_shard(t["id"], t["claim_token"], "done", {})
    check("shortened batch completes with every shard done",
          svc.get_batch("short")["state"] == "completed", hits)


def _empty_manifest(svc: QueueService, clock: Clock, hits: list[str]) -> None:
    svc.create_batch("empty")
    items = shards("empty", "v1", 4)
    token = svc.claim_task("A", kind="plan")["claim_token"]
    svc.add_manifest_chunk(
        "empty", token, {"start_seq": 0, "shards": items,
                         "source": manifest_source(items)},
    )
    batch = svc.complete_manifest("empty", token, source=manifest_source([]))
    check("empty manifest overrides the stale prefix and completes at once",
          batch["state"] == "completed" and batch["total_shards"] == 0
          and svc.claim_task("v", kind="shard") is None, hits)


def _restart_handover(svc: QueueService, clock: Clock,
                      hits: list[str]) -> None:
    svc.create_batch("restart")
    items = shards("restart", "v1", 8)
    src = manifest_source(items)
    token = svc.claim_task("A", kind="plan")["claim_token"]
    for start in range(0, 6, 3):
        svc.add_manifest_chunk(
            "restart", token,
            {"start_seq": start, "shards": items[start:start + 3], "source": src},
        )
    assert svc.manifest_progress("restart")["next_seq"] == 6
    svc.reset_claims_on_startup()  # the restart hook
    progress = svc.manifest_progress("restart")
    check("restart keeps the accepted prefix and its version digest",
          progress["next_seq"] == 6 and progress["source"] == src, hits)
    # the old claim is dead; a fresh planner continues from seq 6
    try:
        svc.add_manifest_chunk(
            "restart", token,
            {"start_seq": 3, "shards": items[3:6], "source": src},
        )
        stale_ok = True
    except LeaseLost:
        stale_ok = False
    check("claim killed by restart cannot upload", not stale_ok, hits)
    fresh = svc.claim_task("B", kind="plan")
    svc.add_manifest_chunk(
        "restart", fresh["claim_token"],
        {"start_seq": 6, "shards": items[6:], "source": src},
    )
    batch = svc.complete_manifest("restart", fresh["claim_token"], source=src)
    check("post-restart hand-over accepts the manifest",
          batch["state"] == "validating" and batch["total_shards"] == 8, hits)
    # an accepted receipt also survives a second restart
    t = svc.claim_task("v", kind="shard")
    svc.submit_shard(t["id"], t["claim_token"], "done", {})
    expected_done = svc.get_batch("restart")["done_shards"]
    svc.reset_claims_on_startup()
    check("restart keeps accepted receipts",
          svc.get_batch("restart")["done_shards"] == expected_done, hits)


def main() -> int:
    hits: list[str] = []
    with tempfile.TemporaryDirectory() as tmp:
        run_backend(
            "sqlite",
            lambda i: SQLiteDriver(os.path.join(tmp, f"q-{i}.sqlite3")),
            hits,
        )
        run_backend(
            "file",
            lambda i: FileDriver(os.path.join(tmp, f"filestore-{i}")),
            hits,
        )
    print()
    if hits:
        print(f"RESULT: FAIL ({len(hits)} check(s) failed)")
        return 1
    print("RESULT: ALL CHECKS PASSED (sqlite + file)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
