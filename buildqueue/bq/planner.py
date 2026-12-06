"""Planning worker process.

Claims ``plan`` tasks, enumerates the local plan document and uploads
the manifest in bounded chunks while continuously renewing the lease.
It resumes from the server-accepted prefix when it takes over a batch
from another planner, so hand-over after lease expiry is safe.

Failure-injection hooks (used by the test fixtures, harmless in normal
operation):

* ``--pause-after N`` sleep ``--pause-seconds S`` after N shards, with
  the heartbeat *stopped* so the lease genuinely expires and another
  process can take over;
* ``--stall`` hold the claim forever without uploading (also without
  heartbeat), simulating a hung planner;
* ``--sleep-seconds S`` throttle each chunk to stress interleaving.
"""

from __future__ import annotations

import argparse
import logging
import os
import threading

from .checksum import read_plan
from .client import APIError, Client
from .storage import manifest_source
from .workers_common import Heartbeat, install_signal_handlers, is_lease_lost

log = logging.getLogger("bq.planner")


class Planner:
    def __init__(
        self,
        client: Client,
        plan_dir: str,
        worker_id: str,
        *,
        chunk_size: int = 16,
        pause_after: int | None = None,
        pause_seconds: float = 0.0,
        stall: bool = False,
        sleep_seconds: float = 0.0,
        exit_when_idle: bool = False,
        max_tasks: int | None = None,
    ):
        self.client = client
        self.plan_dir = plan_dir
        self.worker_id = worker_id
        self.chunk_size = max(1, chunk_size)
        self.pause_after = pause_after
        self.pause_seconds = pause_seconds
        self.stall = stall
        self.sleep_seconds = sleep_seconds
        self.exit_when_idle = exit_when_idle
        self.max_tasks = max_tasks
        self.handled = 0

    # ------------------------------------------------------------------ #
    def run(self, stop_event: threading.Event) -> int:
        while not stop_event.is_set():
            if self.max_tasks is not None and self.handled >= self.max_tasks:
                return 0
            claimed = self.client.claim(self.worker_id, kind="plan", wait=15.0)
            if not claimed:
                if self.exit_when_idle:
                    log.info("[%s] no plan task available; exiting", self.worker_id)
                    return 0
                continue
            task = claimed["task"]
            token = claimed["token"]
            batch_id = task["batch_id"]
            try:
                self._handle(batch_id, token, task, stop_event)
                self.handled += 1
            except APIError as exc:
                if is_lease_lost(exc):
                    log.warning(
                        "[%s] lost plan task for %s, another planner takes over",
                        self.worker_id,
                        batch_id,
                    )
                    continue
                raise
            if stop_event.is_set():
                return 0
        return 0

    # ------------------------------------------------------------------ #
    def _handle(
        self,
        batch_id: str,
        token: str,
        task: dict,
        stop_event: threading.Event,
    ) -> None:
        plan_path = os.path.join(self.plan_dir, batch_id + ".plan.json")
        doc = read_plan(plan_path)
        shards = doc["plan"]
        log.info(
            "[%s] planning %s: %d shard(s) from %s",
            self.worker_id,
            batch_id,
            len(shards),
            plan_path,
        )

        heartbeat = Heartbeat(
            self.client, task["id"], token, self._lease_seconds(task)
        )
        heartbeat.start()
        try:
            # The digest identifies this exact manifest version.  A worker
            # taking over from another one compares it with the digest the
            # server staged; same digest -> resume, different -> restart at 0.
            source = manifest_source(shards)
            progress = self.client.manifest_progress(batch_id)
            if progress.get("source") == source and progress["next_seq"] <= len(shards):
                start = progress["next_seq"]
                log.info(
                    "[%s] resuming %s from seq %d (%d shard(s) total)",
                    self.worker_id,
                    batch_id,
                    start,
                    len(shards),
                )
            else:
                start = 0
                log.info(
                    "[%s] starting new manifest version for %s at seq 0",
                    self.worker_id,
                    batch_id,
                )

            if self.stall:
                # hang without heartbeat: lease must expire and be reclaimed
                heartbeat.stop()
                heartbeat.join()
                log.warning("[%s] stalling on %s until killed", self.worker_id, batch_id)
                while not stop_event.wait(1.0):
                    pass
                return

            while start < len(shards):
                if heartbeat.lost:
                    raise APIError(409, {"error": "lease_lost", "message": "heartbeat failed"})
                chunk = shards[start : start + self.chunk_size]
                self.client.append_manifest(batch_id, token, chunk, start,
                                            source=source)
                log.info(
                    "[%s] uploaded %s seq %d..%d",
                    self.worker_id,
                    batch_id,
                    start,
                    start + len(chunk) - 1,
                )
                start += len(chunk)
                # pause hook: deliberately let the lease lapse
                if self.pause_after is not None and start >= self.pause_after and start < len(shards):
                    log.warning(
                        "[%s] pausing upload of %s for %.1fs (heartbeat stopped)",
                        self.worker_id,
                        batch_id,
                        self.pause_seconds,
                    )
                    heartbeat.stop()
                    heartbeat.join()
                    stop_event.wait(self.pause_seconds)
                    if stop_event.is_set():
                        return
                    raise APIError(409, {"error": "lease_lost", "message": "paused until expiry"})
                if self.sleep_seconds:
                    stop_event.wait(self.sleep_seconds)

            batch = self.client.complete_manifest(
                batch_id, token, source=source, declared_count=len(shards)
            )["batch"]
            log.info(
                "[%s] manifest of %s accepted; batch state=%s total=%d",
                self.worker_id,
                batch_id,
                batch["state"],
                batch["total_shards"],
            )
        finally:
            heartbeat.stop()
            heartbeat.join(timeout=2.0)

    @staticmethod
    def _lease_seconds(task: dict) -> float:
        if task.get("claimed_at") and task.get("lease_expires_at"):
            return max(1.0, task["lease_expires_at"] - task["claimed_at"])
        return 15.0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Build-queue planning worker")
    p.add_argument("--url", default="http://127.0.0.1:8088")
    p.add_argument("--plan-dir", required=True, help="directory with <batch>.plan.json")
    p.add_argument("--worker-id", default=f"planner-{os.getpid()}")
    p.add_argument("--chunk-size", type=int, default=16)
    p.add_argument("--pause-after", type=int, default=None)
    p.add_argument("--pause-seconds", type=float, default=0.0)
    p.add_argument("--stall", action="store_true")
    p.add_argument("--sleep-seconds", type=float, default=0.0)
    p.add_argument("--exit-when-idle", action="store_true",
                   help="exit after one long-poll window with no plan task")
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
    planner = Planner(
        client,
        args.plan_dir,
        args.worker_id,
        chunk_size=args.chunk_size,
        pause_after=args.pause_after,
        pause_seconds=args.pause_seconds,
        stall=args.stall,
        sleep_seconds=args.sleep_seconds,
        exit_when_idle=args.exit_when_idle,
        max_tasks=args.max_tasks,
    )
    return planner.run(stop_event)


if __name__ == "__main__":
    raise SystemExit(main())
