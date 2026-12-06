"""In-process driver conformance tests.

The exact same scenario suite runs against both storage drivers with a
hand-controlled clock, so lease-expiry and restart semantics are
deterministic and fast.
"""

from __future__ import annotations

import os
import tempfile
import unittest

from bq.errors import Conflict, InvalidRequest, LeaseLost, NotFound
from bq.file_store import FileDriver
from bq.service import QueueService
from bq.sqlite_store import SQLiteDriver
from bq.storage import CLAIMED, DONE, PENDING, manifest_source


class FakeClock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def _shards(n: int) -> list[dict]:
    return [
        {"shard_id": f"s{i:04d}", "size": 10 + i, "checksum": f"h{i}"}
        for i in range(n)
    ]


class DriverConformance:
    """Mixin; concrete subclasses supply make_driver()."""

    def make_driver(self, path: str):
        raise NotImplementedError

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = FakeClock()
        driver = self.make_driver(self.tmp.name)
        self.svc = QueueService(driver, capacity=2, lease_seconds=5.0, clock=self.clock)

    def tearDown(self) -> None:
        self.svc.close()
        self.tmp.cleanup()

    # ------------------------------------------------------------------ #
    def test_create_batch_starts_with_pending_plan(self):
        self.svc.create_batch("b1")
        batch = self.svc.get_batch("b1")
        self.assertEqual(batch["state"], "planning")
        task = self.svc.claim_task("w1", kind="plan")
        self.assertEqual(task["kind"], "plan")
        self.assertEqual(task["state"], CLAIMED)

    def test_capacity_bounds_plan_and_shard_together(self):
        for b in ("b1", "b2", "b3"):
            self.svc.create_batch(b)
        t1 = self.svc.claim_task("w")  # plan b1
        t2 = self.svc.claim_task("w")  # plan b2
        self.assertIsNone(self.svc.claim_task("w"))  # capacity 2 reached
        # finishing one task frees a slot again (b2 plan is still held)
        self.svc.fail_batch("b1", t1["claim_token"], "x")
        t3 = self.svc.claim_task("w")
        self.assertEqual(t3["kind"], "plan")
        self.assertEqual(t3["batch_id"], "b3")

    def test_capacity_one_drains_entire_large_manifest(self):
        svc = QueueService(self.svc.driver, capacity=1, lease_seconds=5.0,
                           clock=self.clock)
        svc.create_batch("big")
        plan = svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        # stream in tiny chunks: memory bounded by chunk, not manifest length
        items = _shards(50)
        for start in range(0, 50, 7):
            svc.add_manifest_chunk(
                "big", token,
                {"start_seq": start, "shards": items[start:start + 7]},
            )
        batch = svc.complete_manifest("big", token)
        self.assertEqual(batch["state"], "validating")
        self.assertEqual(batch["total_shards"], 50)
        # shards cannot be claimed until the manifest is accepted (proven above)
        done = 0
        while True:
            task = svc.claim_task("v", kind="shard")
            if task is None:
                break
            svc.submit_shard(task["id"], task["claim_token"], "done", {"i": done})
            done += 1
        self.assertEqual(done, 50)
        self.assertEqual(svc.get_batch("big")["state"], "completed")

    def test_empty_manifest_completes_immediately(self):
        self.svc.create_batch("empty")
        plan = self.svc.claim_task("p", kind="plan")
        batch = self.svc.complete_manifest("empty", plan["claim_token"])
        self.assertEqual(batch["state"], "completed")
        self.assertEqual(batch["total_shards"], 0)
        self.assertIsNone(self.svc.claim_task("v", kind="shard"))

    def test_manifest_requires_live_claim(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        self.clock.advance(6)  # lease (5s) expires
        with self.assertRaises(LeaseLost):
            self.svc.add_manifest_chunk(
                "b", plan["claim_token"], {"start_seq": 0, "shards": _shards(2)}
            )
        with self.assertRaises(LeaseLost):
            self.svc.complete_manifest("b", plan["claim_token"])

    def test_expired_lease_is_handed_over_and_old_token_rejected(self):
        self.svc.create_batch("b")
        first = self.svc.claim_task("wA", kind="plan")
        self.assertEqual(first["attempts"], 1)
        self.clock.advance(5.1)
        second = self.svc.claim_task("wB", kind="plan")
        self.assertEqual(second["id"], first["id"])
        self.assertEqual(second["attempts"], 2)
        # the old owner can no longer append with its stale token
        with self.assertRaises(LeaseLost):
            self.svc.add_manifest_chunk(
                "b", first["claim_token"],
                {"start_seq": 0, "shards": _shards(1)},
            )
        # the new owner can
        progress = self.svc.add_manifest_chunk(
            "b", second["claim_token"],
            {"start_seq": 0, "shards": _shards(3)},
        )
        self.assertEqual(progress["accepted"], 3)

    def test_renew_keeps_lease_alive(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("w", kind="plan")
        self.clock.advance(4.0)
        renewed = self.svc.renew_task(plan["id"], plan["claim_token"])
        self.assertGreater(renewed["lease_expires_at"], plan["lease_expires_at"])
        self.clock.advance(4.0)  # would have expired without renewal
        self.svc.add_manifest_chunk(
            "b", plan["claim_token"],
            {"start_seq": 0, "shards": _shards(1)},
        )
        with self.assertRaises(LeaseLost):
            self.svc.renew_task(plan["id"], "wrong-token")

    def test_shard_receipt_requires_live_claim(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        self.svc.add_manifest_chunk(
            "b", plan["claim_token"],
            {"start_seq": 0, "shards": _shards(2)},
        )
        self.svc.complete_manifest("b", plan["claim_token"])
        shard = self.svc.claim_task("vA", kind="shard")
        self.clock.advance(5.1)  # lease expires
        with self.assertRaises(LeaseLost):
            self.svc.submit_shard(shard["id"], shard["claim_token"], "done", {})
        # another worker picks it up and the receipt is accepted
        again = self.svc.claim_task("vB", kind="shard")
        self.assertEqual(again["id"], shard["id"])
        self.svc.submit_shard(again["id"], again["claim_token"], "done", {})
        last = self.svc.claim_task("vB", kind="shard")
        self.svc.submit_shard(last["id"], last["claim_token"], "failed",
                              {"reason": "boom"})
        batch = self.svc.get_batch("b")
        self.assertEqual(batch["state"], "completed")  # failures still finish batch
        self.assertEqual(batch["done_shards"], 1)
        self.assertEqual(batch["failed_shards"], 1)

    def test_restart_keeps_accepted_results_but_drops_leases(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        self.svc.add_manifest_chunk(
            "b", plan["claim_token"],
            {"start_seq": 0, "shards": _shards(4)},
        )
        self.svc.complete_manifest("b", plan["claim_token"])
        s1 = self.svc.claim_task("v", kind="shard")
        self.svc.submit_shard(s1["id"], s1["claim_token"], "done", {})
        s2 = self.svc.claim_task("v", kind="shard")  # left claimed across restart
        self.assertEqual(s2["state"], CLAIMED)

        released = self.svc.reset_claims_on_startup()
        self.assertEqual(released, 1)
        # accepted manifest + receipt survived
        batch = self.svc.get_batch("b")
        self.assertEqual(batch["total_shards"], 4)
        self.assertEqual(batch["done_shards"], 1)
        # stale token rejected after restart; unfinished work continues
        with self.assertRaises(LeaseLost):
            self.svc.submit_shard(s2["id"], s2["claim_token"], "done", {})
        again = self.svc.claim_task("v2", kind="shard")
        self.assertEqual(again["id"], s2["id"])
        self.assertEqual(again["state"], CLAIMED)
        for remaining in range(3):
            t = again if remaining == 0 else self.svc.claim_task("v2", kind="shard")
            self.svc.submit_shard(t["id"], t["claim_token"], "done", {})
        self.assertEqual(self.svc.get_batch("b")["state"], "completed")

    def test_chunk_idempotency_gap_and_resume(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 0, "shards": _shards(4)}
        )
        # identical re-delivery of an accepted prefix is idempotent
        progress = self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 2, "shards": _shards(4)[2:4]}
        )
        self.assertEqual(progress["next_seq"], 4)
        # conflicting shard_id at an accepted seq rejected
        with self.assertRaises(Conflict):
            self.svc.add_manifest_chunk(
                "b", token,
                {"start_seq": 3, "shards": [{"shard_id": "different"}]},
            )
        # gaps rejected
        with self.assertRaises(InvalidRequest):
            self.svc.add_manifest_chunk(
                "b", token, {"start_seq": 9, "shards": [{"shard_id": "x"}]}
            )
        # takeover resume view
        self.assertEqual(self.svc.manifest_progress("b")["next_seq"], 4)

    def test_no_shard_claim_before_manifest_accepted(self):
        self.svc.create_batch("b")
        self.svc.claim_task("p", kind="plan")
        self.assertIsNone(self.svc.claim_task("v", kind="shard"))

    def test_pagination_does_not_whole_load_manifest(self):
        self.svc.create_batch("big")
        plan = self.svc.claim_task("p", kind="plan")
        items = _shards(500)
        for start in range(0, 500, 37):
            self.svc.add_manifest_chunk(
                "big", plan["claim_token"],
                {"start_seq": start, "shards": items[start:start + 37]},
            )
        self.svc.complete_manifest("big", plan["claim_token"])
        page = self.svc.list_shards("big", offset=480, limit=50)
        self.assertEqual(page["total"], 500)
        self.assertEqual([s["seq"] for s in page["shards"]], list(range(480, 500)))
        with self.assertRaises(NotFound):
            self.svc.list_shards("nope", 0, 10)

    def test_paused_planner_does_not_block_other_batches(self):
        # capacity 2: a planner holding (but not progressing) batch A
        # still leaves room for batch B's shards to be claimed and accepted
        self.svc.create_batch("A")
        self.svc.create_batch("B")
        plan_a = self.svc.claim_task("pA", kind="plan")  # slot 1, held
        # get B's manifest accepted so its shards become eligible
        plan_b = self.svc.claim_task("pB", kind="plan")  # slot 2
        self.svc.add_manifest_chunk(
            "B", plan_b["claim_token"],
            {"start_seq": 0, "shards": _shards(3)},
        )
        self.svc.complete_manifest("B", plan_b["claim_token"])
        # B's plan task is done now -> slot 2 free, even though A stalls
        shard = self.svc.claim_task("v", kind="shard")
        self.assertEqual(shard["batch_id"], "B")
        self.svc.submit_shard(shard["id"], shard["claim_token"], "done", {})
        # meanwhile A's stale upload is still rejected: claim stays authoritative
        self.clock.advance(6)
        with self.assertRaises(LeaseLost):
            self.svc.add_manifest_chunk(
                "A", plan_a["claim_token"],
                {"start_seq": 0, "shards": _shards(1)},
            )

    def _begin_validating(self, batch_id: str, shards: list[dict]) -> str:
        """Create a batch and drive its manifest to accepted ('validating')."""
        self.svc.create_batch(batch_id)
        plan = self.svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        self.svc.add_manifest_chunk(
            batch_id, token,
            {"start_seq": 0, "shards": shards,
             "source": manifest_source(shards)},
        )
        self.svc.complete_manifest(batch_id, token, source=manifest_source(shards))
        return token

    def test_same_source_resumes_only_missing_chunks(self):
        self.svc.create_batch("b")
        first = self.svc.claim_task("wA", kind="plan")
        items = _shards(10)
        src = manifest_source(items)
        self.svc.add_manifest_chunk(
            "b", first["claim_token"],
            {"start_seq": 0, "shards": items[:4], "source": src},
        )
        # re-run of the *same* plan resumes: identical prefix is idempotent,
        # only the missing suffix is appended
        progress = self.svc.add_manifest_chunk(
            "b", first["claim_token"],
            {"start_seq": 0, "shards": items[:4], "source": src},
        )
        self.assertEqual(progress["next_seq"], 4)
        progress = self.svc.add_manifest_chunk(
            "b", first["claim_token"],
            {"start_seq": 4, "shards": items[4:], "source": src},
        )
        self.assertEqual(progress["next_seq"], 10)
        self.svc.complete_manifest("b", first["claim_token"], source=src)
        self.assertEqual(self.svc.get_batch("b")["state"], "validating")
        self.assertEqual(self.svc.manifest_progress("b")["source"], src)

    def test_source_handover_resume_and_stale_upload_rejected(self):
        self.svc.create_batch("b")
        first = self.svc.claim_task("wA", kind="plan")
        items = _shards(12)
        src = manifest_source(items)
        self.svc.add_manifest_chunk(
            "b", first["claim_token"],
            {"start_seq": 0, "shards": items[:5], "source": src},
        )
        self.clock.advance(5.1)  # lease lost
        second = self.svc.claim_task("wB", kind="plan")
        self.assertEqual(second["attempts"], 2)
        progress = self.svc.manifest_progress("b")
        self.assertEqual(progress["next_seq"], 5)
        self.assertEqual(progress["source"], src)
        # same plan resumes from seq 5
        self.svc.add_manifest_chunk(
            "b", second["claim_token"],
            {"start_seq": 5, "shards": items[5:], "source": src},
        )
        # the stale owner cannot append or complete any more
        with self.assertRaises(LeaseLost):
            self.svc.add_manifest_chunk(
                "b", first["claim_token"],
                {"start_seq": 0, "shards": items[:5], "source": src},
            )
        with self.assertRaises(LeaseLost):
            self.svc.complete_manifest("b", first["claim_token"], source=src)
        self.svc.complete_manifest("b", second["claim_token"], source=src)
        self.assertEqual(self.svc.get_batch("b")["total_shards"], 12)

    def test_revised_manifest_discards_stale_prefix(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        old = _shards(6)
        new = [
            {"shard_id": f"r{i:04d}", "size": 20 + i, "checksum": f"new{i}"}
            for i in range(4)
        ]
        old_src = manifest_source(old)
        new_src = manifest_source(new)
        self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 0, "shards": old[:3], "source": old_src}
        )
        self.assertIsNone(self.svc.claim_task("v", kind="shard"))
        # new version: prefix is rolled back to seq 0 before appending
        progress = self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 0, "shards": new[:2], "source": new_src}
        )
        self.assertEqual(progress["next_seq"], 2)
        # and the remainder of the new version lands at seq 2
        self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 2, "shards": new[2:], "source": new_src}
        )
        self.svc.complete_manifest("b", token, source=new_src)
        batch = self.svc.get_batch("b")
        self.assertEqual(batch["state"], "validating")
        self.assertEqual(batch["total_shards"], len(new))
        page = self.svc.list_shards("b", 0, 100)
        self.assertEqual([s["payload"]["shard_id"] for s in page["shards"]],
                         [s["shard_id"] for s in new])
        self.assertEqual(self.svc.manifest_progress("b")["source"], new_src)
        # the superseded version never becomes claimable
        task = self.svc.claim_task("v", kind="shard")
        self.assertEqual(task["payload"]["shard_id"], new[0]["shard_id"])

    def test_shortened_manifest_needs_full_acceptance_then_completes(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        long_items = _shards(10)
        short = long_items[:3]
        self.svc.add_manifest_chunk(
            "b", token,
            {"start_seq": 0, "shards": long_items[:6],
             "source": manifest_source(long_items)},
        )
        # a shortened re-plan must not complete with the stale accepted prefix
        short_src = manifest_source(short)
        with self.assertRaises(Conflict):
            self.svc.complete_manifest("b", token, source=short_src)
        self.assertEqual(self.svc.get_batch("b")["state"], "planning")
        # the first chunk of the new version rolls the stale prefix back
        self.assertEqual(self.svc.manifest_progress("b")["next_seq"], 6)
        self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 0, "shards": short, "source": short_src}
        )
        self.assertEqual(self.svc.manifest_progress("b")["next_seq"], 3)
        batch = self.svc.complete_manifest("b", token, source=short_src)
        self.assertEqual(batch["state"], "validating")
        self.assertEqual(batch["total_shards"], 3)
        while True:
            t = self.svc.claim_task("v", kind="shard")
            if t is None:
                break
            self.svc.submit_shard(t["id"], t["claim_token"], "done", {})
        self.assertEqual(self.svc.get_batch("b")["state"], "completed")
        # dispatch matched the shortened manifest in order
        page = self.svc.list_shards("b", 0, 100)
        self.assertEqual([s["payload"]["shard_id"] for s in page["shards"]],
                         [s["shard_id"] for s in short])
        self.assertEqual([s["state"] for s in page["shards"]], [DONE] * 3)

    def test_empty_manifest_overrides_stale_prefix(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        items = _shards(4)
        self.svc.add_manifest_chunk(
            "b", token,
            {"start_seq": 0, "shards": items, "source": manifest_source(items)},
        )
        batch = self.svc.complete_manifest("b", token, source=manifest_source([]))
        self.assertEqual(batch["state"], "completed")
        self.assertEqual(batch["total_shards"], 0)
        self.assertIsNone(self.svc.claim_task("v", kind="shard"))

    def test_restart_keeps_manifest_source_for_resume(self):
        items = _shards(8)
        src = manifest_source(items)
        self._begin_validating("b", items)
        self.svc.claim_task("v", kind="shard")  # left claimed across restart
        s = self.svc.claim_task("v", kind="shard")
        self.svc.submit_shard(s["id"], s["claim_token"], "done", {})
        self.svc.reset_claims_on_startup()
        progress = self.svc.manifest_progress("b")
        self.assertEqual(progress["next_seq"], 8)
        self.assertEqual(progress["source"], src)
        # a re-run of the same plan is a no-op resume: nothing to upload
        nxt = self.svc.claim_task("v2", kind="shard")
        self.assertIsNotNone(nxt)
        self.svc.submit_shard(nxt["id"], nxt["claim_token"], "done", {})

    def test_late_receipt_from_superseded_claim_is_rejected(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        self.svc.add_manifest_chunk(
            "b", plan["claim_token"],
            {"start_seq": 0, "shards": _shards(2),
             "source": manifest_source(_shards(2))},
        )
        self.svc.complete_manifest("b", plan["claim_token"],
                                   source=manifest_source(_shards(2)))
        first = self.svc.claim_task("vA", kind="shard")
        self.clock.advance(5.1)  # lease lapses; vB takes over
        second = self.svc.claim_task("vB", kind="shard")
        self.assertEqual(second["id"], first["id"])
        self.svc.submit_shard(second["id"], second["claim_token"], "done", {})
        # the superseded claim's late receipt must not be treated as a replay
        with self.assertRaises(LeaseLost):
            self.svc.submit_shard(first["id"], first["claim_token"], "done", {})
        # but the very claim that produced the receipt may retry idempotently
        replay = self.svc.submit_shard(second["id"], second["claim_token"],
                                       "done", {})
        self.assertEqual(replay["state"], DONE)

    def test_complete_rejects_partially_staged_manifest(self):
        self.svc.create_batch("b")
        plan = self.svc.claim_task("p", kind="plan")
        token = plan["claim_token"]
        items = _shards(4)
        src = manifest_source(items)
        self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 0, "shards": items[:2], "source": src}
        )
        with self.assertRaises(Conflict):
            self.svc.complete_manifest("b", token, source=src, declared_count=4)
        self.assertEqual(self.svc.get_batch("b")["state"], "planning")
        # the missing tail is appended and the full manifest is then accepted
        self.svc.add_manifest_chunk(
            "b", token, {"start_seq": 2, "shards": items[2:], "source": src}
        )
        batch = self.svc.complete_manifest("b", token, source=src, declared_count=4)
        self.assertEqual(batch["state"], "validating")
        self.assertEqual(batch["total_shards"], 4)

    def test_stats_report_in_flight(self):
        self.svc.create_batch("b1")
        self.svc.create_batch("b2")
        self.svc.claim_task("w", kind="plan")
        self.svc.claim_task("w", kind="plan")
        stats = self.svc.stats()
        self.assertEqual(stats["in_flight"], 2)
        self.clock.advance(10)
        # expired leases no longer count as in-flight even before reclaim
        self.assertEqual(self.svc.stats()["in_flight"], 0)
        # and the next claim cycle hands the expired task to a new attempt
        reclaimed = self.svc.claim_task("w2")
        self.assertEqual(reclaimed["attempts"], 2)


class TestSQLiteDriver(DriverConformance, unittest.TestCase):
    def make_driver(self, path: str):
        return SQLiteDriver(os.path.join(path, "q.sqlite3"))


class TestFileDriver(DriverConformance, unittest.TestCase):
    def make_driver(self, path: str):
        return FileDriver(os.path.join(path, "filestore"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
