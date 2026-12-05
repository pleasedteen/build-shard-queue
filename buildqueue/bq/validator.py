"""Shard validation worker process.

Claims ``shard`` tasks, validates the shard payload on disk and posts
the receipt.  A receipt is only accepted while the claim is live, so
every submission is wrapped by a heartbeat; if the lease is lost the
computed result is simply discarded and another worker redoes the work.

Failure-injection hooks for the test fixtures:

* ``--hold-only`` validate nothing and hold every claim without
  heartbeat until the lease expires (drives validator hand-over);
* ``--fail-every N`` mark every Nth shard failed (real failed receipts);
* ``--work-seconds S`` simulated per-shard duration.
"""

from __future__ import annotations

import argparse
import logging
import os
import threading

from .checksum import resolve_shard_file, sha256_file
from .client import APIError, Client
from .workers_common import Heartbeat, install_signal_handlers, is_lease_lost

log = logging.getLogger("bq.validator")


class Validator:
    def __init__(
        self,
        client: Client,
        plan_dir: str,
        worker_id: str,
        *,
        hold_only: bool = False,
        fail_every: int | None = None,
        work_seconds: float = 0.0,
        seen_counter: dict | None = None,
        exit_when_idle: bool = False,
        max_tasks: int | None = None,
    ):
        self.client = client
        self.plan_dir = plan_dir
        self.worker_id = worker_id
        self.hold_only = hold_only
        self.fail_every = fail_every
        self.work_seconds = work_seconds
        self._seen = seen_counter if seen_counter is not None else {"n": 0}
        self.exit_when_idle = exit_when_idle
        self.max_tasks = max_tasks
        self.handled: list[str] = []

    # ------------------------------------------------------------------ #
    def run(self, stop_event: threading.Event) -> int:
        while not stop_event.is_set():
            if self.max_tasks is not None and len(self.handled) >= self.max_tasks:
                return 0
            claimed = self.client.claim(self.worker_id, kind="shard", wait=15.0)
            if not claimed:
                if self.exit_when_idle:
                    log.info("[%s] no shard task available; exiting", self.worker_id)
                    return 0
                continue
            task = claimed["task"]
            token = claimed["token"]
            try:
                self._handle(task, token, stop_event)
            except APIError as exc:
                if is_lease_lost(exc):
                    log.warning(
                        "[%s] lost shard %s (%s), another validator takes over",
                        self.worker_id,
                        task["id"][:10],
                        task["payload"].get("shard_id"),
                    )
                    continue
                raise
        return 0

    # ------------------------------------------------------------------ #
    def _handle(self, task: dict, token: str, stop_event: threading.Event) -> None:
        tid = task["id"]
        shard = task["payload"]
        shard_id = shard.get("shard_id", "?")
        lease = self._lease_seconds(task)
        heartbeat = Heartbeat(self.client, tid, token, lease)
        heartbeat.start()
        try:
            if self.hold_only:
                # deliberately stop the heartbeat and wait out the lease
                heartbeat.stop()
                heartbeat.join()
                log.warning("[%s] holding %s until lease expiry", self.worker_id, shard_id)
                stop_event.wait(lease + 1.5)
                return

            if self.work_seconds:
                stop_event.wait(self.work_seconds)
                if stop_event.is_set():
                    return

            status, detail = self._validate(task)
            if heartbeat.lost:
                raise APIError(409, {"error": "lease_lost", "message": "heartbeat failed"})
            self.client.submit_shard(tid, token, status, detail)
            self._seen["n"] += 1
            self.handled.append(shard_id)
            log.info(
                "[%s] shard %s -> %s %s",
                self.worker_id,
                shard_id,
                status,
                detail.get("actual", ""),
            )
        finally:
            heartbeat.stop()
            heartbeat.join(timeout=2.0)

    # ------------------------------------------------------------------ #
    def _validate(self, task: dict) -> tuple[str, dict]:
        shard = task["payload"]
        plan_dir = os.path.join(self.plan_dir, task["batch_id"])
        path = resolve_shard_file(plan_dir, shard)
        if self.fail_every and (self._seen["n"] + 1) % self.fail_every == 0:
            return "failed", {"reason": "injected failure", "shard_id": shard["shard_id"]}
        try:
            actual = sha256_file(path)
        except FileNotFoundError:
            return "failed", {"reason": f"shard file missing: {path}"}
        expected = shard.get("checksum")
        detail = {
            "shard_id": shard["shard_id"],
            "expected": expected,
            "actual": actual,
            "path": path,
        }
        if expected is not None and actual != expected:
            detail["reason"] = "checksum mismatch"
            return "failed", detail
        return "done", detail

    @staticmethod
    def _lease_seconds(task: dict) -> float:
        if task.get("claimed_at") and task.get("lease_expires_at"):
            return max(1.0, task["lease_expires_at"] - task["claimed_at"])
        return 15.0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Build-queue shard validator")
    p.add_argument("--url", default="http://127.0.0.1:8088")
    p.add_argument(
        "--plan-dir",
        required=True,
        help="root containing per-batch directories with shard files",
    )
    p.add_argument("--worker-id", default=f"validator-{os.getpid()}")
    p.add_argument("--hold-only", action="store_true")
    p.add_argument("--fail-every", type=int, default=None)
    p.add_argument("--work-seconds", type=float, default=0.0)
    p.add_argument("--exit-when-idle", action="store_true",
                   help="exit after one long-poll window with no shard task")
    p.add_argument("--max-tasks", type=int, default=None)
    p.add_argument("--log-level", default="INFO")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    stop_event = threading.Event()
    install_signal_handlers(stop_event)
    client = Client(args.url)
    validator = Validator(
        client,
        args.plan_dir,
        args.worker_id,
        hold_only=args.hold_only,
        fail_every=args.fail_every,
        work_seconds=args.work_seconds,
        exit_when_idle=args.exit_when_idle,
        max_tasks=args.max_tasks,
    )
    return validator.run(stop_event)


if __name__ == "__main__":
    raise SystemExit(main())
