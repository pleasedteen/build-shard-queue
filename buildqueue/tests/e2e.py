"""End-to-end multiprocess scenarios.

Real OS processes are launched with :mod:`subprocess`:

* one queue server (SQLite by default, ``--store file`` exercises the
  file driver instead),
* several planning and validation worker processes,
* deliberately misbehaving workers (stalled heartbeat, lease holds) to
  prove lease hand-over,
* a full server restart to prove durable state and continued progress.

Run via ``python tests/run_all.py`` or directly::

    python tests/e2e.py --store sqlite
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from bq.client import Client  # noqa: E402
from bq.fixture_gen import generate  # noqa: E402

LEASE_SECONDS = 3.0
CAPACITY = 2


def log(msg: str) -> None:
    print(f"  {msg}", flush=True)


class ProcessGroup:
    def __init__(self, workdir: str):
        self.workdir = workdir
        self.procs: list[subprocess.Popen] = []
        self.logs: dict[str, str] = {}

    def start(self, name: str, argv: list[str]) -> subprocess.Popen:
        log_path = os.path.join(self.workdir, f"{name}.log")
        self.logs[name] = log_path
        fh = open(log_path, "w", encoding="utf-8")
        proc = subprocess.Popen(  # noqa: S603 - fully controlled argv
            [sys.executable] + argv,
            cwd=ROOT,
            stdout=fh,
            stderr=subprocess.STDOUT,
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
        )
        self.procs.append(proc)
        return proc

    def stop_all(self) -> None:
        for proc in self.procs:
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + 8
        for proc in self.procs:
            remaining = max(0.1, deadline - time.monotonic())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        self.procs.clear()

    def stop(self, proc: subprocess.Popen) -> None:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=8)
        if proc in self.procs:
            self.procs.remove(proc)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_healthy(client: Client, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    last_exc: Exception | None = None
    while time.monotonic() < deadline:
        try:
            client.health()
            return
        except Exception as exc:  # server starting or restarting
            last_exc = exc
            time.sleep(0.2)
    raise RuntimeError(f"server did not become healthy: {last_exc}")


def wait_for_batch(client: Client, batch_id: str, states: set[str],
                   timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        batch = client.get_batch(batch_id)
        if batch["state"] in states:
            return batch
        time.sleep(0.25)
    raise AssertionError(
        f"batch {batch_id} did not reach {states} within {timeout}s; "
        f"last={client.get_batch(batch_id)}"
    )


class Server:
    def __init__(self, group: ProcessGroup, store: str, db_target: str,
                 port: int):
        self.group = group
        self.store = store
        self.db_target = db_target
        self.port = port
        self.proc: subprocess.Popen | None = None

    def start(self) -> None:
        argv = [
            "-m", "bq.cli", "serve",
            "--store", self.store,
            "--db", self.db_target,
            "--host", "127.0.0.1",
            "--port", str(self.port),
            "--capacity", str(CAPACITY),
            "--lease", str(LEASE_SECONDS),
            "--log-level", "INFO",
        ]
        self.proc = self.group.start(f"server-{self.port}", argv)
        wait_healthy(Client(self.url))

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        assert self.proc is not None
        self.group.stop(self.proc)
        self.proc = None


# ---------------------------------------------------------------------- #
# scenarios
# ---------------------------------------------------------------------- #
def scenario_full_pipeline(group: ProcessGroup, server: Server,
                           fixtures: str) -> None:
    """Section 1: multi-process dispatch of several batches."""
    client = Client(server.url)
    generate(fixtures, "normal-a", shards=24, shard_kb=2)
    generate(fixtures, "normal-b", shards=18, shard_kb=2)
    generate(fixtures, "empty-c", shards=0)
    for bid in ("normal-a", "normal-b", "empty-c"):
        client.create_batch(bid)

    group.start("planner-1", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-1", "--chunk-size", "5",
        "--max-tasks", "3", "--exit-when-idle",
    ])
    for i in range(2):
        group.start(f"validator-{i}", [
            "-m", "bq.validator", "--url", server.url,
            "--plan-dir", fixtures,
            f"--worker-id=validator-{i}",
            "--max-tasks", "21", "--exit-when-idle",
        ])

    empty = wait_for_batch(client, "empty-c", {"completed"}, 30)
    assert empty["total_shards"] == 0, "empty manifest must complete directly"
    log("empty manifest batch completed immediately")

    for bid, total in (("normal-a", 24), ("normal-b", 18)):
        batch = wait_for_batch(client, bid, {"completed"}, 45)
        assert batch["done_shards"] == total, f"{bid}: {batch}"
        assert batch["failed_shards"] == 0
        page = client.list_shards(bid, limit=200)
        assert page["total"] == total
        assert all(s["state"] == "done" for s in page["shards"])
        checksummed = all(
            s["result"] and s["result"]["detail"].get("actual")
            == s["payload"]["checksum"]
            for s in page["shards"]
        )
        assert checksummed, f"{bid}: checksum results missing/mismatched"
        log(f"{bid}: {total} shards validated by worker processes")

    stats = client.health()["stats"]
    assert stats["in_flight"] == 0, stats
    log("all work drained; in-flight counter back to zero")


def scenario_planner_handover(group: ProcessGroup, server: Server,
                              fixtures: str) -> None:
    """Section 2: stalled planner loses the lease; a second planner resumes."""
    client = Client(server.url)
    generate(fixtures, "pause-d", shards=30, shard_kb=1)
    client.create_batch("pause-d")

    # this planner uploads 10 shards then lets the lease lapse
    stalled = group.start("planner-stalled", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-stalled",
        "--chunk-size", "5", "--pause-after", "10",
        "--pause-seconds", "30",
    ])
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if client.manifest_progress("pause-d")["accepted"] >= 10:
            break
        time.sleep(0.2)
    assert client.manifest_progress("pause-d")["accepted"] == 10
    log("stalled planner uploaded 10 shards, then its heartbeat stopped")

    # wait long enough for the lease to expire and be reclaimed
    time.sleep(LEASE_SECONDS + 1.5)
    group.start("planner-rescue", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-rescue", "--chunk-size", "7",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    batch = wait_for_batch(client, "pause-d", {"validating", "completed"}, 30)
    assert batch["total_shards"] == 30
    log(f"rescue planner resumed from seq 10; manifest accepted ({batch['state']})")

    group.stop(stalled)  # it is still sleeping out its pause
    group.start("validator-d", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-d",
        "--max-tasks", "30", "--exit-when-idle",
    ])
    wait_for_batch(client, "pause-d", {"completed"}, 30)
    page = client.list_shards("pause-d", limit=200)
    assert page["total"] == 30 and all(s["state"] == "done" for s in page["shards"])
    # evidence that hand-over really happened
    assert any(s["attempts"] >= 1 for s in page["shards"])
    log("pause-d completed after planner lease hand-over")


def scenario_validator_handover(group: ProcessGroup, server: Server,
                                fixtures: str) -> None:
    """Section 3: a validator that holds claims without heartbeat is replaced."""
    client = Client(server.url)
    generate(fixtures, "hold-e", shards=8, shard_kb=1)
    client.create_batch("hold-e")
    group.start("planner-e", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-e", "--chunk-size", "4",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    # the bad validator grabs claims but never renews or submits
    holder = group.start("validator-hold", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-hold", "--hold-only",
    ])
    wait_for_batch(client, "hold-e", {"validating", "completed"}, 20)
    group.start("validator-rescue", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-rescue",
        "--max-tasks", "8", "--exit-when-idle",
    ])
    batch = wait_for_batch(client, "hold-e", {"completed"}, 40)
    assert batch["done_shards"] == 8, batch
    page = client.list_shards("hold-e", limit=50)
    reclaimed = [s for s in page["shards"] if s["attempts"] >= 2]
    assert reclaimed, "expected at least one shard reclaimed after lease expiry"
    log(f"hold-e completed; {len(reclaimed)} shard(s) reclaimed from the dead validator")
    group.stop(holder)


def scenario_restart(group: ProcessGroup, server: Server,
                     fixtures: str) -> None:
    """Section 4: restart mid-flight; durable results survive, work resumes."""
    client = Client(server.url)
    generate(fixtures, "restart-f", shards=24, shard_kb=1)
    client.create_batch("restart-f")
    group.start("planner-f", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-f", "--chunk-size", "6",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    # throttled validators keep work genuinely in flight at restart time
    for i in range(2):
        group.start(f"validator-f-{i}", [
            "-m", "bq.validator", "--url", server.url,
            "--plan-dir", fixtures,
            f"--worker-id=validator-f-{i}", "--work-seconds", "1.5",
            "--max-tasks", "24", "--exit-when-idle",
        ])
    wait_for_batch(client, "restart-f", {"validating"}, 20)

    # kill the server as soon as validation is partial but unfinished
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        b = client.get_batch("restart-f")
        if 2 <= b["done_shards"] < 24:
            break
        time.sleep(0.1)
    before = client.get_batch("restart-f")
    assert before["state"] == "validating" and before["done_shards"] >= 2, before
    assert before["done_shards"] < 24, "batch must still be in flight at restart"
    log(f"stopping server with {before['done_shards']}/24 shards already accepted")

    # stop the whole process group (server + all workers)
    group.stop_all()
    assert server.proc is not None
    server.stop()

    server.start()  # same on-disk target; claims reset on startup
    restarted = Client(server.url)
    retained = restarted.get_batch("restart-f")
    assert retained["done_shards"] == before["done_shards"], retained
    assert retained["state"] == "validating", retained
    log(f"restart confirmed: {retained['done_shards']} accepted results retained")

    group.start("planner-f2", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-f2",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    group.start("validator-f2", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-f2",
        "--max-tasks", "24", "--exit-when-idle",
    ])
    final = wait_for_batch(restarted, "restart-f", {"completed"}, 45)
    assert final["done_shards"] == 24 and final["failed_shards"] == 0, final
    log("restart-f drained to completion after restart")


def scenario_failed_shard(group: ProcessGroup, server: Server,
                          fixtures: str) -> None:
    """Section 5: real checksum failure is recorded; batch still completes."""
    client = Client(server.url)
    generate(fixtures, "bad-g", shards=6, shard_kb=1, corrupt=2)
    client.create_batch("bad-g")
    group.start("planner-g", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-g",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    group.start("validator-g", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-g",
        "--max-tasks", "6", "--exit-when-idle",
    ])
    batch = wait_for_batch(client, "bad-g", {"completed"}, 30)
    assert batch["total_shards"] == 6
    assert batch["done_shards"] == 5 and batch["failed_shards"] == 1, batch
    page = client.list_shards("bad-g", limit=50)
    bad = next(s for s in page["shards"] if s["state"] == "failed")
    assert bad["result"]["detail"]["reason"] == "checksum mismatch"
    log("bad-g: tampered shard reported checksum mismatch, batch still completed")


# ---------------------------------------------------------------------- #
def run(store: str) -> int:
    tmp = tempfile.mkdtemp(prefix="bq-e2e-")
    fixtures = os.path.join(tmp, "fixtures")
    run_dir = os.path.join(tmp, "run")
    os.makedirs(run_dir)
    os.makedirs(fixtures)
    db_target = (
        os.path.join(run_dir, "queue.sqlite3")
        if store == "sqlite"
        else os.path.join(run_dir, "filestore")
    )
    port = free_port()
    group = ProcessGroup(run_dir)
    server = Server(group, store, db_target, port)
    started = time.monotonic()
    failures: list[str] = []

    sections = [
        ("multi-process dispatch", scenario_full_pipeline),
        ("planner lease hand-over", scenario_planner_handover),
        ("validator lease hand-over", scenario_validator_handover),
        ("server restart durability", scenario_restart),
        ("failed checksum receipt", scenario_failed_shard),
    ]
    try:
        server.start()
        for title, fn in sections:
            print(f"\n[scenario] {title} ({store})", flush=True)
            t0 = time.monotonic()
            try:
                fn(group, server, fixtures)
            except Exception as exc:  # keep going so all failures are reported
                failures.append(f"{title}: {exc!r}")
                print(f"  FAILED: {exc!r}", flush=True)
            else:
                print(f"  PASS ({time.monotonic() - t0:.1f}s)", flush=True)
    finally:
        group.stop_all()
        if server.proc is not None:
            server.stop()

    elapsed = time.monotonic() - started
    print("\n" + "=" * 64)
    if failures:
        print(f"E2E ({store}) FAILED in {elapsed:.1f}s:")
        for f in failures:
            print(f"  - {f}")
        print(f"\nworker/server logs: {run_dir}")
        shutil.rmtree(tmp, ignore_errors=True)
        return 1
    print(f"E2E ({store}) ALL SCENARIOS PASSED in {elapsed:.1f}s")
    shutil.rmtree(tmp, ignore_errors=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--store", choices=["sqlite", "file"], default="sqlite")
    args = parser.parse_args()
    return run(args.store)


if __name__ == "__main__":
    raise SystemExit(main())
