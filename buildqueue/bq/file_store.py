"""Local-file persistence driver.

The whole queue state lives in one JSON document written atomically
(temp file + ``os.replace``) and guarded by an ``fcntl`` advisory lock,
which serializes writers across threads *and* processes.  Reads take a
shared lock so they never observe a half-written file.

The on-disk model mirrors the SQLite schema one-to-one; the same
payload validation helpers are reused.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import secrets
import tempfile
import threading
from typing import Any, Optional

from .errors import Conflict, InvalidRequest, LeaseLost, NotFound
from .sqlite_store import _validate_shard_list, _chunk_start
from .storage import (
    B_COMPLETED,
    B_FAILED,
    B_PLANNING,
    B_VALIDATING,
    CLAIMED,
    DONE,
    FAILED,
    PENDING,
    PLAN,
    PLAN_SEQ,
    SHARD,
    Driver,
    EMPTY_MANIFEST_SOURCE,
    shard_identity,
)


class FileDriver(Driver):
    def __init__(self, directory: str):
        os.makedirs(directory, exist_ok=True)
        self._dir = directory
        self._state_path = os.path.join(directory, "state.json")
        self._lock_path = os.path.join(directory, "state.lock")
        self._lock_file = open(self._lock_path, "a+")
        self._tlock = threading.RLock()
        if not os.path.exists(self._state_path):
            self._atomic_write({"batches": {}, "tasks": {}})

    # ------------------------------------------------------------------ #
    # low-level state access
    # ------------------------------------------------------------------ #
    def _atomic_write(self, state: dict[str, Any]) -> None:
        fd, tmp = tempfile.mkstemp(dir=self._dir, prefix=".state.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w") as fh:
                json.dump(state, fh, separators=(",", ":"))
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self._state_path)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp)
            raise

    @contextlib.contextmanager
    def _locked(self, write: bool):
        with self._tlock:
            fcntl.flock(
                self._lock_file.fileno(),
                fcntl.LOCK_EX if write else fcntl.LOCK_SH,
            )
            try:
                with open(self._state_path, "r") as fh:
                    state = json.load(fh)
                if write:
                    yield state
                    self._atomic_write(state)
                else:
                    yield state
            finally:
                fcntl.flock(self._lock_file.fileno(), fcntl.LOCK_UN)

    def _get_batch(self, state, batch_id: str) -> dict[str, Any]:
        batch = state["batches"].get(batch_id)
        if batch is None:
            raise NotFound(f"batch {batch_id!r} not found")
        return batch

    def _plan_task(self, state, batch_id: str) -> dict[str, Any]:
        for task in state["tasks"].values():
            if task["batch_id"] == batch_id and task["kind"] == PLAN:
                return task
        raise NotFound("planning task missing")  # pragma: no cover - invariant

    @staticmethod
    def _require_live_plan(task: dict[str, Any], token: str, now: float) -> None:
        if task["state"] != CLAIMED or task["claim_token"] != token:
            raise LeaseLost("planning claim is no longer valid")
        if task["lease_expires_at"] is None or task["lease_expires_at"] <= now:
            raise LeaseLost("planning lease has expired")

    @staticmethod
    def _shards_of(state, batch_id: str) -> list[dict[str, Any]]:
        out = [
            t
            for t in state["tasks"].values()
            if t["batch_id"] == batch_id and t["kind"] == SHARD
        ]
        out.sort(key=lambda t: t["seq"])
        return out

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #
    def reset_claims_on_startup(self) -> int:
        with self._locked(True) as state:
            n = 0
            for task in state["tasks"].values():
                if task["state"] == CLAIMED:
                    self._release_to_pending(task)
                    n += 1
            return n

    @staticmethod
    def _release_to_pending(task: dict[str, Any]) -> None:
        task["state"] = PENDING
        task["claim_token"] = None
        task["claim_worker"] = None
        task["claimed_at"] = None
        task["lease_expires_at"] = None

    # ------------------------------------------------------------------ #
    # batches
    # ------------------------------------------------------------------ #
    def create_batch(self, batch_id: str, now: float) -> dict[str, Any]:
        with self._locked(True) as state:
            if batch_id in state["batches"]:

                raise Conflict(f"batch {batch_id!r} already exists")
            state["batches"][batch_id] = {
                "id": batch_id,
                "state": B_PLANNING,
                "manifest_source": None,
                "total_shards": 0,
                "done_shards": 0,
                "failed_shards": 0,
                "error": None,
                "created_at": now,
                "updated_at": now,
                "completed_at": None,
            }
            plan_id = "task-" + secrets.token_hex(12)
            state["tasks"][plan_id] = {
                "id": plan_id,
                "batch_id": batch_id,
                "kind": PLAN,
                "seq": PLAN_SEQ,
                "state": PENDING,
                "claim_token": None,
                "claim_worker": None,
                "attempts": 0,
                "payload": {},
                "result": None,
                "replayed_token": None,
                "created_at": now,
                "claimed_at": None,
                "lease_expires_at": None,
                "updated_at": now,
            }
            return dict(state["batches"][batch_id])

    def get_batch(self, batch_id: str) -> dict[str, Any]:
        with self._locked(False) as state:
            return dict(self._get_batch(state, batch_id))

    # ------------------------------------------------------------------ #
    # claiming
    # ------------------------------------------------------------------ #
    def claim_task(self, capacity, lease_seconds, worker, now, kind=None) -> Optional[dict[str, Any]]:
        with self._locked(True) as state:
            # 1. expire stale leases
            for task in state["tasks"].values():
                if (
                    task["state"] == CLAIMED
                    and task["lease_expires_at"] is not None
                    and task["lease_expires_at"] <= now
                ):
                    self._release_to_pending(task)
            # 2. shared in-flight budget
            in_flight = sum(
                1 for t in state["tasks"].values() if t["state"] == CLAIMED
            )
            if in_flight >= capacity:
                return None
            # 3. oldest eligible pending task, plan first
            candidates = [
                t
                for t in state["tasks"].values()
                if t["state"] == PENDING
                and (kind is None or t["kind"] == kind)
                and (
                    t["kind"] == PLAN
                    or state["batches"][t["batch_id"]]["state"] == B_VALIDATING
                )
            ]
            if not candidates:
                return None
            candidates.sort(
                key=lambda t: (0 if t["kind"] == PLAN else 1, t["seq"], t["created_at"])
            )
            task = candidates[0]
            token = secrets.token_hex(20)
            task["state"] = CLAIMED
            task["claim_token"] = token
            task["claim_worker"] = worker
            task["attempts"] += 1
            task["claimed_at"] = now
            task["lease_expires_at"] = now + lease_seconds
            task["updated_at"] = now
            return json.loads(json.dumps(task))

    def renew_task(self, task_id, token, lease_seconds, now) -> dict[str, Any]:
        with self._locked(True) as state:
            task = state["tasks"].get(task_id)
            if task is None:
                raise NotFound(f"task {task_id!r} not found")
            if task["state"] != CLAIMED or task["claim_token"] != token:
                raise LeaseLost("claim no longer held by this worker")
            if task["lease_expires_at"] <= now:
                raise LeaseLost("lease already expired")
            task["lease_expires_at"] = now + lease_seconds
            task["updated_at"] = now
            return json.loads(json.dumps(task))

    def get_task(self, task_id: str) -> dict[str, Any]:
        with self._locked(False) as state:
            task = state["tasks"].get(task_id)
            if task is None:
                raise NotFound(f"task {task_id!r} not found")
            return json.loads(json.dumps(task))

    # ------------------------------------------------------------------ #
    # manifest
    # ------------------------------------------------------------------ #
    def add_manifest_chunk(self, batch_id, token, shards, now) -> dict[str, Any]:
        parsed = _validate_shard_list(shards)
        source = parsed["source"]
        with self._locked(True) as state:
            batch = self._get_batch(state, batch_id)
            if batch["state"] != B_PLANNING:

                raise Conflict(f"batch is {batch['state']}, not accepting manifest")
            plan = self._plan_task(state, batch_id)
            self._require_live_plan(plan, token, now)

            if source is not None and source != batch.get("manifest_source"):
                # Different manifest version: discard the staged prefix of the
                # superseded version (shards of a planning batch are never
                # claimable, so all of them are still pending) and start over.
                for tid in [
                    t["id"]
                    for t in self._shards_of(state, batch_id)
                ]:
                    del state["tasks"][tid]
                batch["manifest_source"] = source
                batch["total_shards"] = 0
                batch["done_shards"] = 0
                batch["failed_shards"] = 0
            elif source is not None and batch.get("manifest_source") is None:
                batch["manifest_source"] = source

            existing = self._shards_of(state, batch_id)
            by_seq = {t["seq"]: t for t in existing}
            next_seq = len(existing)
            start = _chunk_start(parsed, next_seq)
            for offset, shard in enumerate(parsed["items"]):
                seq = start + offset
                if seq < next_seq:
                    if (
                        shard_identity(by_seq[seq]["payload"])
                        != shard_identity(shard)
                    ):

                        raise Conflict(
                            f"seq {seq} already accepted with a different payload"
                        )
                    continue
                if seq != next_seq:
                    raise InvalidRequest(
                        f"manifest gap: expected seq {next_seq}, got {seq}"
                    )
                tid = "task-" + secrets.token_hex(12)
                state["tasks"][tid] = {
                    "id": tid,
                    "batch_id": batch_id,
                    "kind": SHARD,
                    "seq": seq,
                    "state": PENDING,
                    "claim_token": None,
                    "claim_worker": None,
                    "attempts": 0,
                    "payload": shard,
                    "result": None,
                    "replayed_token": None,
                    "created_at": now,
                    "claimed_at": None,
                    "lease_expires_at": None,
                    "updated_at": now,
                }
                next_seq += 1
            batch["updated_at"] = now
            return {"accepted": next_seq, "next_seq": next_seq}

    def complete_manifest(
        self, batch_id, token, now, source=None, declared_count=None
    ) -> dict[str, Any]:
        with self._locked(True) as state:
            batch = self._get_batch(state, batch_id)
            if batch["state"] != B_PLANNING:

                raise Conflict(f"batch is {batch['state']}, manifest already closed")
            plan = self._plan_task(state, batch_id)
            self._require_live_plan(plan, token, now)
            total = len(self._shards_of(state, batch_id))
            if source is not None and source != batch.get("manifest_source"):
                if total:
                    # Do not accept a manifest whose chunks were never staged
                    # under this version.  Only an empty manifest may win.
                    if source != EMPTY_MANIFEST_SOURCE:
                        raise Conflict(
                            "manifest version changed; upload the new manifest "
                            "before completing"
                        )
                    for tid in [t["id"] for t in self._shards_of(state, batch_id)]:
                        del state["tasks"][tid]
                    total = 0
                batch["manifest_source"] = source
            if declared_count is not None and declared_count != total:
                raise Conflict(
                    f"manifest incomplete: {total} shard(s) staged, "
                    f"{declared_count} declared"
                )
            if total == 0:
                batch["state"] = B_COMPLETED
                batch["total_shards"] = 0
                batch["completed_at"] = now
            else:
                batch["state"] = B_VALIDATING
                batch["total_shards"] = total
            batch["updated_at"] = now
            self._release_to_pending(plan)
            plan["state"] = DONE
            plan["result"] = {"total_shards": total}
            plan["updated_at"] = now
            return dict(batch)

    def fail_batch(self, batch_id, token, reason, now) -> dict[str, Any]:
        with self._locked(True) as state:
            batch = self._get_batch(state, batch_id)
            if batch["state"] not in (B_PLANNING, B_VALIDATING):

                raise Conflict(f"batch is already {batch['state']}")
            plan = self._plan_task(state, batch_id)
            self._require_live_plan(plan, token, now)
            batch["state"] = B_FAILED
            batch["error"] = str(reason)[:1000]
            batch["updated_at"] = now
            plan["state"] = FAILED
            plan["result"] = {"error": str(reason)[:1000]}
            plan["updated_at"] = now
            return dict(batch)

    def get_manifest_progress(self, batch_id: str) -> dict[str, Any]:
        with self._locked(False) as state:
            batch = self._get_batch(state, batch_id)
            n = len(self._shards_of(state, batch_id))
            return {
                "accepted": n,
                "next_seq": n,
                "source": batch.get("manifest_source"),
            }

    # ------------------------------------------------------------------ #
    # shard receipts
    # ------------------------------------------------------------------ #
    def submit_shard(self, task_id, token, status, detail, now) -> dict[str, Any]:
        if status not in (DONE, FAILED):
            raise InvalidRequest("status must be 'done' or 'failed'")
        if not isinstance(detail, dict):
            raise InvalidRequest("detail must be an object")
        with self._locked(True) as state:
            task = state["tasks"].get(task_id)
            if task is None:
                raise NotFound(f"task {task_id!r} not found")
            if task["kind"] != SHARD:
                raise InvalidRequest("task is not a shard task")
            if task["state"] in (DONE, FAILED):
                # Idempotent only for the claim that produced the receipt.
                # A stale owner retrying after a hand-over is refused.
                if task.get("replayed_token") not in (None, token):
                    raise LeaseLost("receipt was accepted under another claim")
                return json.loads(json.dumps(task))
            if task["state"] != CLAIMED:
                # pending (e.g. after restart or lease hand-over): stale token
                raise LeaseLost("shard claim is no longer valid")
            if task["claim_token"] != token or task["lease_expires_at"] <= now:
                raise LeaseLost("shard claim expired or held by another worker")
            task["state"] = status
            task["result"] = {"status": status, "detail": detail}
            task["replayed_token"] = token
            task["claim_token"] = None
            task["claim_worker"] = None
            task["claimed_at"] = None
            task["lease_expires_at"] = None
            task["updated_at"] = now
            batch = state["batches"][task["batch_id"]]
            if status == DONE:
                batch["done_shards"] += 1
            else:
                batch["failed_shards"] += 1
            if (
                batch["state"] == B_VALIDATING
                and batch["done_shards"] + batch["failed_shards"]
                >= batch["total_shards"]
            ):
                batch["state"] = B_COMPLETED
                batch["completed_at"] = now
            batch["updated_at"] = now
            return json.loads(json.dumps(task))

    # ------------------------------------------------------------------ #
    # queries
    # ------------------------------------------------------------------ #
    def list_shards(self, batch_id, offset, limit) -> dict[str, Any]:
        with self._locked(False) as state:
            self._get_batch(state, batch_id)
            shards = self._shards_of(state, batch_id)
            page = [json.loads(json.dumps(t)) for t in shards[offset : offset + limit]]
            return {
                "total": len(shards),
                "offset": offset,
                "limit": limit,
                "shards": page,
            }

    def stats(self, now: float) -> dict[str, Any]:
        with self._locked(False) as state:
            task_states: dict[str, int] = {}
            batch_states: dict[str, int] = {}
            in_flight = 0
            for t in state["tasks"].values():
                task_states[t["state"]] = task_states.get(t["state"], 0) + 1
                if (
                    t["state"] == CLAIMED
                    and t["lease_expires_at"] is not None
                    and t["lease_expires_at"] > now
                ):
                    in_flight += 1
            for b in state["batches"].values():
                batch_states[b["state"]] = batch_states.get(b["state"], 0) + 1
            return {
                "tasks": task_states,
                "batches": batch_states,
                "in_flight": in_flight,
            }

    def close(self) -> None:
        self._lock_file.close()
