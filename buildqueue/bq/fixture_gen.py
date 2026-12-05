"""Generate deterministic build/validation fixtures.

For a batch ``B`` it creates under ``--out``:

* ``plans/B.plan.json``           -- the planning input (manifest source)
* ``B/<file>``                    -- shard payload files
* ``B.plan.json`` contains size + sha256 checksum of every shard
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os


def generate(out_dir: str, batch_id: str, shards: int, *, shard_kb: int = 4,
             corrupt: int | None = None) -> str:
    plans_dir = os.path.join(out_dir, "plans")
    batch_dir = os.path.join(out_dir, batch_id)
    os.makedirs(plans_dir, exist_ok=True)
    os.makedirs(batch_dir, exist_ok=True)
    entries = []
    for i in range(shards):
        name = f"shard-{i:04d}.bin"
        path = os.path.join(batch_dir, name)
        payload = (f"buildqueue fixture batch={batch_id} shard={i}\n".encode() * 128)
        payload = payload[: shard_kb * 1024] or b"x"
        with open(path, "wb") as fh:
            fh.write(payload)
        checksum = hashlib.sha256(payload).hexdigest()
        if corrupt is not None and i == corrupt:
            # tamper the file but keep the original checksum in the plan
            with open(path, "r+b") as fh:
                fh.seek(0)
                fh.write(b"CORRUPTED-PAYLOAD")
        entries.append(
            {
                "shard_id": f"{batch_id}-s{i:04d}",
                "file": name,
                "size": len(payload),
                "checksum": checksum,
            }
        )
    plan_path = os.path.join(plans_dir, batch_id + ".plan.json")
    with open(plan_path, "w", encoding="utf-8") as fh:
        json.dump({"batch_id": batch_id, "plan": entries}, fh, indent=2)
    return plan_path


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Generate build queue fixtures")
    p.add_argument("--out", required=True)
    p.add_argument("--batch-id", required=True)
    p.add_argument("--shards", type=int, default=20)
    p.add_argument("--shard-kb", type=int, default=4)
    p.add_argument("--corrupt-index", type=int, default=None,
                   help="index of a shard whose payload is tampered (validation must fail)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    path = generate(
        args.out, args.batch_id, args.shards,
        shard_kb=args.shard_kb, corrupt=args.corrupt_index,
    )
    print(f"wrote {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
