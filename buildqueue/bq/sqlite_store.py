"""SQLite persistence driver (WAL mode).

All state transitions happen inside short ``BEGIN IMMEDIATE``
transactions, so claims, manifest appends and receipts are atomic even
with many API threads.  Reads are ordinary WAL snapshots.
"""

from __future__ import annotations

import json
import secrets
import sqlite3
import threading
from typing import Any, Optional

from .errors import Conflict, InvalidRequest, LeaseLost, NotFound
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

_SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id            TEXT PRIMARY KEY,
    state         TEXT NOT NULL,
    manifest_source TEXT,
    total_shards  INTEGER NOT NULL DEFAULT 0,
    done_shards   INTEGER NOT NULL DEFAULT 0,
    failed_shards INTEGER NOT NULL DEFAULT 0,
    error         TEXT,
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL,
    completed_at  REAL
);
CREATE TABLE IF NOT EXISTS tasks (
    id                TEXT PRIMARY KEY,
    batch_id          TEXT NOT NULL REFERENCES batches(id),
    kind              TEXT NOT NULL,
    seq               INTEGER NOT NULL,
    state             TEXT NOT NULL,
    claim_token       TEXT,
    claim_worker      TEXT,
    attempts          INTEGER NOT NULL DEFAULT 0,
    payload           TEXT NOT NULL DEFAULT '{}',
    result            TEXT,
    replayed_token    TEXT,
    created_at        REAL NOT NULL,
    claimed_at        REAL,
    lease_expires_at  REAL,
    updated_at        REAL NOT NULL,
    UNIQUE(batch_id, kind, seq)
);
CREATE INDEX IF NOT EXISTS idx_tasks_claim
    ON tasks(state, kind, seq);
CREATE INDEX IF NOT EXISTS idx_tasks_batch
    ON tasks(batch_id, kind, seq);
"""

# plan tasks always sort before shard tasks regardless of alphabetical order
_ORDER = "CASE kind WHEN 'plan' THEN 0 ELSE 1 END, seq, created_at"


class SQLiteDriver(Driver):
    def __init__(self, path: str):
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path, check_same_thread=False, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute(f"PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)
        # migrate a database created before manifest-source tracking
        cols = {
            r["name"]
            for r in self._conn.execute("PRAGMA table_info(batches)").fetchall()
        }
        if "manifest_source" not in cols:
            self._conn.execute(
                "ALTER TABLE batches ADD COLUMN manifest_source TEXT"
            )
        task_cols = {
            r["name"]
            for r in self._conn.execute("PRAGMA table_info(tasks)").fetchall()
        }
        if "replayed_token" not in task_cols:
            self._conn.execute(
                "ALTER TABLE tasks ADD COLUMN replayed_token TEXT"
            )

    # ------------------------------------------------------------------ #
    # helpers
    # ------------------------------------------------------------------ #
    def _task_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["payload"] = json.loads(d.get("payload") or "{}")
        d["result"] = json.loads(d["result"]) if d.get("result") else None
        return d

    def _batch_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return dict(row)

    def _get_batch_row(self, conn, batch_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM batches WHERE id=?", (batch_id,)
        ).fetchone()
        if row is None:
            raise NotFound(f"batch {batch_id!r} not found")
        return row

    def _plan_task_row(self, conn, batch_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM tasks WHERE batch_id=? AND kind=?",
            (batch_id, PLAN),
        ).fetchone()
        if row is None:  # pragma: no cover - invariant
            raise NotFound("planning task missing")
        return row

    @staticmethod
    def _require_live_plan(row: sqlite3.Row, token: str, now: float) -> None:
        if row["state"] != CLAIMED or row["claim_token"] != token:
            raise LeaseLost("planning claim is no longer valid")
        if row["lease_expires_at"] is None or row["lease_expires_at"] <= now:
            raise LeaseLost("planning lease has expired")

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #
    def reset_claims_on_startup(self) -> int:
        with self._lock, self._conn:
            cur = self._conn.execute(
                """UPDATE tasks
                   SET state=?, claim_token=NULL, claim_worker=NULL,
                       claimed_at=NULL, lease_expires_at=NULL,
                       updated_at=updated_at
                 WHERE state=?""",
                (PENDING, CLAIMED),
            )
            return cur.rowcount

    # ------------------------------------------------------------------ #
    # batches
    # ------------------------------------------------------------------ #
    def create_batch(self, batch_id: str, now: float) -> dict[str, Any]:
        with self._lock, self._conn:
            conn = self._conn
            conn.execute(
                """INSERT INTO batches(id, state, created_at, updated_at)
                   VALUES(?, ?, ?, ?)""",
                (batch_id, B_PLANNING, now, now),
            )
            conn.execute(
                """INSERT INTO tasks(id, batch_id, kind, seq, state,
                                     payload, created_at, updated_at)
                   VALUES(?, ?, ?, ?, ?, '{}', ?, ?)""",
                (
                    "task-" + secrets.token_hex(12),
                    batch_id,
                    PLAN,
                    PLAN_SEQ,
                    PENDING,
                    now,
                    now,
                ),
            )
            return self._batch_dict(self._get_batch_row(conn, batch_id))

    def get_batch(self, batch_id: str) -> dict[str, Any]:
        with self._lock:
            return self._batch_dict(self._get_batch_row(self._conn, batch_id))

    # ------------------------------------------------------------------ #
    # claiming
    # ------------------------------------------------------------------ #
    def claim_task(
        self,
        capacity: int,
        lease_seconds: float,
        worker: str,
        now: float,
        kind: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        with self._lock, self._conn:
            conn = self._conn
            # 1. reclaim everything whose lease has lapsed
            conn.execute(
                """UPDATE tasks
                      SET state=?, claim_token=NULL, claim_worker=NULL,
                          claimed_at=NULL, lease_expires_at=NULL
                    WHERE state=? AND lease_expires_at <= ?""",
                (PENDING, CLAIMED, now),
            )
            # 2. shared in-flight budget covers BOTH plan and shard tasks
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE state=?", (CLAIMED,)
            ).fetchone()
            if row["n"] >= capacity:
                return None
            # 3. oldest eligible task; shards only of batches past planning
            sql = [
                "SELECT t.* FROM tasks t",
                " JOIN batches b ON b.id = t.batch_id",
                " WHERE t.state=?",
                " AND (t.kind='plan' OR b.state=?)",
            ]
            params: list[Any] = [PENDING, B_VALIDATING]
            if kind in (PLAN, SHARD):
                sql.append(" AND t.kind=?")
                params.append(kind)
            sql.append(f" ORDER BY {_ORDER} LIMIT 1")
            row = conn.execute("".join(sql), params).fetchone()
            if row is None:
                return None
            token = secrets.token_hex(20)
            expires = now + lease_seconds
            conn.execute(
                """UPDATE tasks
                      SET state=?, claim_token=?, claim_worker=?,
                          attempts=attempts+1, claimed_at=?,
                          lease_expires_at=?, updated_at=?
                    WHERE id=? AND state=?""",
                (CLAIMED, token, worker, now, expires, now, row["id"], PENDING),
            )
            row = conn.execute("SELECT * FROM tasks WHERE id=?", (row["id"],)).fetchone()
            return self._task_dict(row)

    def renew_task(self, task_id, token, lease_seconds, now) -> dict[str, Any]:
        with self._lock, self._conn:
            conn = self._conn
            row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound(f"task {task_id!r} not found")
            if row["state"] != CLAIMED or row["claim_token"] != token:
                raise LeaseLost("claim no longer held by this worker")
            if row["lease_expires_at"] <= now:
                raise LeaseLost("lease already expired")
            expires = now + lease_seconds
            conn.execute(
                "UPDATE tasks SET lease_expires_at=?, updated_at=? WHERE id=?",
                (expires, now, task_id),
            )
            row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            return self._task_dict(row)

    def get_task(self, task_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE id=?", (task_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"task {task_id!r} not found")
            return self._task_dict(row)

    # ------------------------------------------------------------------ #
    # planning / manifest
    # ------------------------------------------------------------------ #
    def add_manifest_chunk(self, batch_id, token, shards, now) -> dict[str, Any]:
        shards = _validate_shard_list(shards)
        source = shards["source"]
        with self._lock, self._conn:
            conn = self._conn
            batch = self._get_batch_row(conn, batch_id)
            if batch["state"] != B_PLANNING:
                raise Conflict(f"batch is {batch['state']}, not accepting manifest")
            plan = self._plan_task_row(conn, batch_id)
            self._require_live_plan(plan, token, now)

            next_seq = conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE batch_id=? AND kind=?",
                (batch_id, SHARD),
            ).fetchone()["n"]
            if source is not None and source != batch["manifest_source"]:
                # A different manifest version: the staged prefix belongs to
                # the superseded version and must not leak into the new one.
                # Shards of a planning batch are never claimable, so every
                # staged task here is still pending; drop them atomically.
                conn.execute(
                    "DELETE FROM tasks WHERE batch_id=? AND kind=?",
                    (batch_id, SHARD),
                )
                conn.execute(
                    """UPDATE batches SET manifest_source=?,
                          total_shards=0, done_shards=0, failed_shards=0,
                          updated_at=? WHERE id=?""",
                    (source, now, batch_id),
                )
                next_seq = 0
            elif source is not None and batch["manifest_source"] is None:
                conn.execute(
                    "UPDATE batches SET manifest_source=? WHERE id=?",
                    (source, batch_id),
                )

            existing = {
                r["seq"]: json.loads(r["payload"])
                for r in conn.execute(
                    "SELECT * FROM tasks WHERE batch_id=? AND kind=? ORDER BY seq",
                    (batch_id, SHARD),
                ).fetchall()
            }
            start = _chunk_start(shards, next_seq)
            for offset, shard in enumerate(shards["items"]):
                seq = start + offset
                if seq < next_seq:
                    # idempotent re-delivery of an already accepted prefix
                    if shard_identity(existing[seq]) != shard_identity(shard):
                        raise Conflict(
                            f"seq {seq} already accepted with a different payload"
                        )
                    continue
                if seq != next_seq:
                    raise InvalidRequest(
                        f"manifest gap: expected seq {next_seq}, got {seq}"
                    )
                conn.execute(
                    """INSERT INTO tasks(id, batch_id, kind, seq, state,
                                         payload, created_at, updated_at)
                       VALUES(?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        "task-" + secrets.token_hex(12),
                        batch_id,
                        SHARD,
                        seq,
                        PENDING,
                        json.dumps(shard, separators=(",", ":")),
                        now,
                        now,
                    ),
                )
                next_seq += 1
            conn.execute(
                "UPDATE batches SET updated_at=? WHERE id=?", (now, batch_id)
            )
            return {"accepted": next_seq, "next_seq": next_seq}

    def complete_manifest(
        self, batch_id, token, now, source=None, declared_count=None
    ) -> dict[str, Any]:
        with self._lock, self._conn:
            conn = self._conn
            batch = self._get_batch_row(conn, batch_id)
            if batch["state"] != B_PLANNING:
                raise Conflict(f"batch is {batch['state']}, manifest already closed")
            plan = self._plan_task_row(conn, batch_id)
            self._require_live_plan(plan, token, now)
            total = conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE batch_id=? AND kind=?",
                (batch_id, SHARD),
            ).fetchone()["n"]
            if source is not None and source != batch["manifest_source"]:
                if total:
                    # A non-empty prefix staged for a different version was
                    # never re-uploaded under the claiming version: refuse
                    # to accept a manifest we do not actually hold.  The
                    # only version that may complete without uploads is the
                    # empty manifest, which wins over the stale prefix.
                    if source != EMPTY_MANIFEST_SOURCE:
                        raise Conflict(
                            "manifest version changed; upload the new manifest "
                            "before completing"
                        )
                    conn.execute(
                        "DELETE FROM tasks WHERE batch_id=? AND kind=?",
                        (batch_id, SHARD),
                    )
                    total = 0
                conn.execute(
                    "UPDATE batches SET manifest_source=? WHERE id=?",
                    (source, batch_id),
                )
            if declared_count is not None and declared_count != total:
                # The claimant did not stage the whole manifest it read:
                # accepting now would silently shorten the plan.
                raise Conflict(
                    f"manifest incomplete: {total} shard(s) staged, "
                    f"{declared_count} declared"
                )
            if total == 0:
                # empty manifest: accepted means immediately complete
                conn.execute(
                    """UPDATE batches SET state=?, total_shards=0,
                          updated_at=?, completed_at=? WHERE id=?""",
                    (B_COMPLETED, now, now, batch_id),
                )
            else:
                conn.execute(
                    """UPDATE batches SET state=?, total_shards=?,
                          updated_at=? WHERE id=?""",
                    (B_VALIDATING, total, now, batch_id),
                )
            conn.execute(
                """UPDATE tasks SET state=?, claim_token=NULL,
                      claim_worker=NULL, claimed_at=NULL,
                      lease_expires_at=NULL, result=?, updated_at=?
                    WHERE id=?""",
                (
                    DONE,
                    json.dumps({"total_shards": total}),
                    now,
                    plan["id"],
                ),
            )
            return self._batch_dict(self._get_batch_row(conn, batch_id))

    def fail_batch(self, batch_id, token, reason, now) -> dict[str, Any]:
        with self._lock, self._conn:
            conn = self._conn
            batch = self._get_batch_row(conn, batch_id)
            if batch["state"] not in (B_PLANNING, B_VALIDATING):
                raise Conflict(f"batch is already {batch['state']}")
            plan = self._plan_task_row(conn, batch_id)
            self._require_live_plan(plan, token, now)
            conn.execute(
                """UPDATE batches SET state=?, error=?, updated_at=? WHERE id=?""",
                (B_FAILED, str(reason)[:1000], now, batch_id),
            )
            conn.execute(
                """UPDATE tasks SET state=?, result=?, updated_at=? WHERE id=?""",
                (FAILED, json.dumps({"error": str(reason)[:1000]}), now, plan["id"]),
            )
            return self._batch_dict(self._get_batch_row(conn, batch_id))

    def get_manifest_progress(self, batch_id: str) -> dict[str, Any]:
        with self._lock:
            batch = self._get_batch_row(self._conn, batch_id)
            n = self._conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE batch_id=? AND kind=?",
                (batch_id, SHARD),
            ).fetchone()["n"]
            return {
                "accepted": n,
                "next_seq": n,
                "source": batch["manifest_source"],
            }

    # ------------------------------------------------------------------ #
    # shard receipts
    # ------------------------------------------------------------------ #
    def submit_shard(self, task_id, token, status, detail, now) -> dict[str, Any]:
        if status not in (DONE, FAILED):
            raise InvalidRequest("status must be 'done' or 'failed'")
        if not isinstance(detail, dict):
            raise InvalidRequest("detail must be an object")
        with self._lock, self._conn:
            conn = self._conn
            row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                raise NotFound(f"task {task_id!r} not found")
            if row["kind"] != SHARD:
                raise InvalidRequest("task is not a shard task")
            if row["state"] in (DONE, FAILED):
                # Idempotent only for the claim that produced the accepted
                # receipt.  A stale owner retrying after another worker took
                # over is a late submission and must be refused.
                if row["replayed_token"] not in (None, token):
                    raise LeaseLost("receipt was accepted under another claim")
                return self._task_dict(row)
            if row["state"] != CLAIMED:
                # pending (e.g. after restart or lease hand-over): stale token
                raise LeaseLost("shard claim is no longer valid")
            if row["claim_token"] != token or row["lease_expires_at"] <= now:
                raise LeaseLost("shard claim expired or held by another worker")
            result = {"status": status, "detail": detail}
            conn.execute(
                """UPDATE tasks SET state=?, result=?, claim_token=NULL,
                      claim_worker=NULL, claimed_at=NULL,
                      lease_expires_at=NULL, replayed_token=?,
                      updated_at=? WHERE id=?""",
                (status, json.dumps(result), token, now, task_id),
            )
            if status == DONE:
                conn.execute(
                    "UPDATE batches SET done_shards=done_shards+1, updated_at=? WHERE id=?",
                    (now, row["batch_id"]),
                )
            else:
                conn.execute(
                    "UPDATE batches SET failed_shards=failed_shards+1, updated_at=? WHERE id=?",
                    (now, row["batch_id"]),
                )
            batch = self._get_batch_row(conn, row["batch_id"])
            if (
                batch["state"] == B_VALIDATING
                and batch["done_shards"] + batch["failed_shards"]
                >= batch["total_shards"]
            ):
                conn.execute(
                    "UPDATE batches SET state=?, completed_at=?, updated_at=? WHERE id=?",
                    (B_COMPLETED, now, now, batch["id"]),
                )
            return self._task_dict(
                conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            )

    # ------------------------------------------------------------------ #
    # queries
    # ------------------------------------------------------------------ #
    def list_shards(self, batch_id, offset, limit) -> dict[str, Any]:
        with self._lock:
            self._get_batch_row(self._conn, batch_id)
            total = self._conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE batch_id=? AND kind=?",
                (batch_id, SHARD),
            ).fetchone()["n"]
            rows = self._conn.execute(
                """SELECT seq, state, attempts, payload, result,
                          lease_expires_at, claim_worker
                     FROM tasks WHERE batch_id=? AND kind=?
                    ORDER BY seq LIMIT ? OFFSET ?""",
                (batch_id, SHARD, limit, offset),
            ).fetchall()
            return {
                "total": total,
                "offset": offset,
                "limit": limit,
                "shards": [self._task_dict(r) for r in rows],
            }

    def stats(self, now: float) -> dict[str, Any]:
        with self._lock:
            c = self._conn
            task_states = dict(
                c.execute("SELECT state, COUNT(*) FROM tasks GROUP BY state").fetchall()
            )
            batch_states = dict(
                c.execute("SELECT state, COUNT(*) FROM batches GROUP BY state").fetchall()
            )
            in_flight = c.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE state=? AND lease_expires_at > ?",
                (CLAIMED, now),
            ).fetchone()["n"]
            return {
                "tasks": task_states,
                "batches": batch_states,
                "in_flight": in_flight,
            }

    def close(self) -> None:
        with self._lock:
            self._conn.close()


# ---------------------------------------------------------------------- #
# payload validation shared with the file driver
# ---------------------------------------------------------------------- #
def _validate_shard_list(body: Any) -> dict[str, Any]:
    if not isinstance(body, dict) or not isinstance(body.get("shards"), list):
        raise InvalidRequest("body must be an object with a 'shards' list")
    start = body.get("start_seq", 0)
    if not isinstance(start, int) or start < 0:
        raise InvalidRequest("start_seq must be a non-negative integer")
    source = body.get("source")
    if source is not None and (
        not isinstance(source, str) or not source.strip()
    ):
        raise InvalidRequest("source must be a non-empty string when given")
    items: list[dict[str, Any]] = []
    for raw in body["shards"]:
        if not isinstance(raw, dict):
            raise InvalidRequest("each shard must be an object")
        shard_id = raw.get("shard_id")
        if not isinstance(shard_id, str) or not shard_id.strip():
            raise InvalidRequest("shard.shard_id is required and must be a string")
        shard: dict[str, Any] = {"shard_id": shard_id}
        if "size" in raw:
            if not isinstance(raw["size"], int) or raw["size"] < 0:
                raise InvalidRequest("shard.size must be a non-negative integer")
            shard["size"] = raw["size"]
        if "checksum" in raw:
            if not isinstance(raw["checksum"], str):
                raise InvalidRequest("shard.checksum must be a string")
            shard["checksum"] = raw["checksum"]
        for key in raw:
            if key not in ("shard_id", "size", "checksum"):
                shard[key] = raw[key]
        items.append(shard)
    return {"start": start, "items": items, "source": source}


def _chunk_start(shards: dict[str, Any], next_seq: int) -> int:
    start = shards["start"]
    if start > next_seq:
        raise InvalidRequest(
            f"manifest gap: next expected seq {next_seq}, chunk starts at {start}"
        )
    return start
