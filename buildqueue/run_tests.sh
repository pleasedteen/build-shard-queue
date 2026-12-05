#!/usr/bin/env bash
# One command: full local test suite, readable output, 80s budget.
# Covers multiprocess dispatch, lease-expiry hand-over and server restart.
set -euo pipefail
cd "$(dirname "$0")"
exec python3 tests/run_all.py "$@"
