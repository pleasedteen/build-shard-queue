"""One-command test entry point.

Runs, in order:

1. driver conformance suite (both SQLite and file drivers, fake clock)
2. offline manifest-version verification on both backends (same-source
   resume, revision rollback, shortening, empty manifest, restart
   hand-over) — one self-contained command
3. multiprocess end-to-end scenarios (real server + worker subprocesses),
   covering dispatch, lease hand-over for planners and validators, a
   manifest revision during hand-over, and a full server restart

Total runtime is checked against an 80-second budget and the output is
human-readable with section banners and a final summary.

Usage:
    python tests/run_all.py                # e2e on SQLite (default)
    python tests/run_all.py --store file   # e2e on the file driver
    python tests/run_all.py --store both   # e2e twice (slower)

The standalone version check is also runnable on its own::

    python tests/verify_manifest_versions.py
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
import unittest

ROOT = sys.path[0] and __file__.rsplit("/tests", 1)[0]
sys.path.insert(0, ROOT)

BUDGET_SECONDS = 80.0


def banner(title: str) -> None:
    print("\n" + "#" * 72)
    print(f"# {title}")
    print("#" * 72, flush=True)


def run_unit_tests() -> tuple[int, int]:
    banner("1/2  driver conformance tests (SQLite + local file, injected clock)")
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromName("tests.conformance")
    runner = unittest.TextTestRunner(verbosity=1)
    result = runner.run(suite)
    return result.testsRun, len(result.failures) + len(result.errors)


def run_version_check() -> int:
    banner("2/3  manifest-version verification (sqlite + file, offline)")
    proc = subprocess.run(
        [sys.executable, "tests/verify_manifest_versions.py"],
        cwd=ROOT,
    )
    return proc.returncode


def run_e2e(store: str) -> int:
    banner(f"3/3  multiprocess end-to-end scenarios (store={store})")
    proc = subprocess.run(
        [sys.executable, "tests/e2e.py", "--store", store],
        cwd=ROOT,
    )
    return proc.returncode


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--store", choices=["sqlite", "file", "both"],
                        default="sqlite")
    args = parser.parse_args()
    started = time.monotonic()
    stores = ("sqlite", "file") if args.store == "both" else (args.store,)

    run_count, unit_failures = run_unit_tests()
    version_failures = run_version_check()
    e2e_failures = 0
    for store in stores:
        e2e_failures += run_e2e(store)

    elapsed = time.monotonic() - started
    print("\n" + "=" * 72)
    print(f"conformance tests: {run_count} run, {unit_failures} failed")
    print(f"manifest versions: {'PASS' if version_failures == 0 else 'FAIL'}")
    print(f"end-to-end suites : {len(stores)} run, {e2e_failures} failed")
    print(f"elapsed           : {elapsed:.1f}s (budget {BUDGET_SECONDS:.0f}s)")
    if elapsed > BUDGET_SECONDS:
        print("RESULT: FAIL (exceeded time budget)")
        return 2
    if unit_failures or version_failures or e2e_failures:
        print("RESULT: FAIL")
        return 1
    print("RESULT: ALL PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
