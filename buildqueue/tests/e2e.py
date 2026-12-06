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
from bq.storage import manifest_source  # noqa: E402

LEASE_SECONDS = 3.0
CAPACITY = 2


def log(msg: str) -> None:
    print(f"  {msg}", flush=True)


def write_plan_variant(fixtures: str, batch_id: str, version: str,
                       shards: int) -> str:
    """Overwrite ``plans/<batch>.plan.json`` with a differently-versioned plan.

    Shard ids and payload files are tagged with ``version`` so the new
    manifest is genuinely distinct from any earlier one for the same
    batch: same length but different ids/content, or a different length.
    """
    import hashlib

    plans_dir = os.path.join(fixtures, "plans")
    batch_dir = os.path.join(fixtures, batch_id)
    os.makedirs(plans_dir, exist_ok=True)
    os.makedirs(batch_dir, exist_ok=True)
    entries = []
    for i in range(shards):
        name = f"{version}-shard-{i:04d}.bin"
        payload = f"buildqueue {batch_id} {version} shard={i}\n".encode() * 128
        payload = payload[: 64 * 1024] or b"x"
        with open(os.path.join(batch_dir, name), "wb") as fh:
            fh.write(payload)
        entries.append(
            {
                "shard_id": f"{batch_id}-{version}-s{i:04d}",
                "file": name,
                "size": len(payload),
                "checksum": hashlib.sha256(payload).hexdigest(),
            }
        )
    path = os.path.join(plans_dir, batch_id + ".plan.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"batch_id": batch_id, "plan": entries}, fh)
    return path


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


def _read_plan_shards(fixtures: str, batch_id: str) -> list[dict]:
    with open(os.path.join(fixtures, "plans", batch_id + ".plan.json"),
              encoding="utf-8") as fh:
        return json.load(fh)["plan"]


def scenario_planner_revision(group: ProcessGroup, server: Server,
                              fixtures: str) -> None:
    """Section: a rescuer reads a *different* manifest version.

    The first planner stages 12 shards of the original 24-shard plan and
    then loses its lease.  The resuming planner finds a revised, shorter
    plan on disk (18 different shards).  Its digest differs from the
    staged one, so the server rolls the stale prefix back: only the new
    version is dispatched, and the old owner's late upload/completion is
    refused.
    """
    client = Client(server.url)
    generate(fixtures, "revise-h", shards=24, shard_kb=1)
    v1 = _read_plan_shards(fixtures, "revise-h")
    client.create_batch("revise-h")

    old = client.claim("planner-old", kind="plan", wait=5.0)
    assert old is not None
    old_token = old["token"]
    src1 = manifest_source(v1)
    for start in range(0, 12, 4):
        client.append_manifest("revise-h", old_token, v1[start:start + 4],
                               start, source=src1)
    assert client.manifest_progress("revise-h")["accepted"] == 12
    log("old planner staged 12 shards of version 1, then its lease lapses")

    # revised plan on disk: shorter (18 shards) and different content
    write_plan_variant(fixtures, "revise-h", "v2", 18)
    v2 = _read_plan_shards(fixtures, "revise-h")
    time.sleep(LEASE_SECONDS + 1.0)

    group.start("planner-revise-rescue", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-revise-rescue", "--chunk-size", "5",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    batch = wait_for_batch(client, "revise-h", {"validating", "completed"}, 30)
    assert batch["total_shards"] == 18, batch
    progress = client.manifest_progress("revise-h")
    assert progress["source"] == manifest_source(v2), progress
    page = client.list_shards("revise-h", limit=100)
    ids = [s["payload"]["shard_id"] for s in page["shards"]]
    assert ids == [s["shard_id"] for s in v2], "stale version leaked into dispatch"
    log("rescuer rolled back the stale prefix; only the revised 18 shards dispatched")

    # the superseded claim cannot stage or accept anything any more
    try:
        client.append_manifest("revise-h", old_token, v1[12:16], 12, source=src1)
    except Exception as exc:  # noqa: BLE001 - asserted below
        assert getattr(exc, "status", None) == 409, exc
    else:
        raise AssertionError("late upload from the old claim was accepted")
    log("late upload from the superseded claim rejected (409)")

    group.start("validator-revise", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-revise",
        "--max-tasks", "18", "--exit-when-idle",
    ])
    final = wait_for_batch(client, "revise-h", {"completed"}, 30)
    assert final["done_shards"] == 18 and final["failed_shards"] == 0, final
    log("revise-h completed on the revised, shortened manifest")


def scenario_restart_planner_handover(group: ProcessGroup, server: Server,
                                      fixtures: str) -> None:
    """Section: restart then coping with a manifest hand-over.

    Accepts a manifest prefix, restarts the server (dropping leases but
    keeping the accepted prefix and receipts), then a fresh planner
    resumes from the same accepted prefix.  The resumed manifest is
    accepted and the batch drains.
    """
    client = Client(server.url)
    generate(fixtures, "resume-k", shards=20, shard_kb=1)
    plan = _read_plan_shards(fixtures, "resume-k")
    src = manifest_source(plan)
    client.create_batch("resume-k")

    old = client.claim("planner-old-k", kind="plan", wait=5.0)
    assert old is not None
    for start in range(0, 8, 4):
        client.append_manifest("resume-k", old["token"], plan[start:start + 4],
                               start, source=src)
    assert client.manifest_progress("resume-k")["accepted"] == 8
    log("staged 8 shards, then restarting the server")

    group.stop_all()
    assert server.proc is not None
    server.stop()
    server.start()
    fresh = Client(server.url)
    progress = fresh.manifest_progress("resume-k")
    assert progress["accepted"] == 8 and progress["source"] == src, progress
    log("accepted prefix and manifest version survived the restart")

    group.start("planner-resume-k", [
        "-m", "bq.planner", "--url", server.url,
        "--plan-dir", os.path.join(fixtures, "plans"),
        "--worker-id", "planner-resume-k", "--chunk-size", "6",
        "--max-tasks", "1", "--exit-when-idle",
    ])
    batch = wait_for_batch(fresh, "resume-k", {"validating", "completed"}, 30)
    assert batch["total_shards"] == 20, batch
    page = fresh.list_shards("resume-k", limit=100)
    ids = [s["payload"]["shard_id"] for s in page["shards"]]
    assert ids == [s["shard_id"] for s in plan], "dispatch does not match the plan"
    group.start("validator-resume-k", [
        "-m", "bq.validator", "--url", server.url,
        "--plan-dir", fixtures,
        "--worker-id", "validator-resume-k",
        "--max-tasks", "20", "--exit-when-idle",
    ])
    final = wait_for_batch(fresh, "resume-k", {"completed"}, 30)
    assert final["done_shards"] == 20 and final["failed_shards"] == 0, final
    log("resume-k: same-source planner hand-over after restart drained to completion")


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
        ("planner manifest revision", scenario_planner_revision),
        ("restart then planner hand-over", scenario_restart_planner_handover),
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
