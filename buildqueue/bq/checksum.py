"""Build/validation fixture helpers.

Plans are small JSON documents::

    {"batch_id": "...", "plan": [{"shard_id": "s0001", "file": "data.bin",
                                  "size": 123, "offset": 0, "checksum": "..."}]}

A validator recomputes the checksum of the shard bytes on disk and
compares it with the manifest value, giving a deterministic, real
validation check rather than a mock sleep.
"""

from __future__ import annotations

import hashlib
import json
import os
from typing import Any

CHUNK = 64 * 1024


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(CHUNK)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def read_plan(plan_path: str) -> dict[str, Any]:
    with open(plan_path, "r", encoding="utf-8") as fh:
        doc = json.load(fh)
    if not isinstance(doc.get("plan"), list):
        raise ValueError(f"{plan_path}: expected a 'plan' list")
    return doc


def resolve_shard_file(plan_dir: str, shard: dict[str, Any]) -> str:
    """Shard files are resolved relative to the plan's directory."""
    path = os.path.join(plan_dir, shard.get("file", shard["shard_id"]))
    return os.path.normpath(path)
