"""Unified command-line entry point.

Examples
--------
Start the queue server with SQLite::

    python -m bq.cli serve --db ./run/queue.sqlite3 --capacity 3 --lease 10

Start with plain files::

    python -m bq.cli serve --store file --db ./run/queuedir --capacity 1

Create a batch / inspect progress::

    python -m bq.cli submit --batch b1
    python -m bq.cli status --batch b1
    python -m bq.cli shards --batch b1
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from .client import Client
from .file_store import FileDriver
from .service import QueueService
from .sqlite_store import SQLiteDriver


def _build_driver(store: str, db: str):
    if store == "sqlite":
        return SQLiteDriver(db)
    if store == "file":
        return FileDriver(db)
    raise ValueError(f"unknown store {store!r}")


def cmd_serve(args: argparse.Namespace) -> int:
    from .server import serve

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    driver = _build_driver(args.store, args.db)
    service = QueueService(
        driver,
        capacity=args.capacity,
        lease_seconds=args.lease,
        max_body_bytes=args.max_body_bytes,
    )
    released = service.reset_claims_on_startup()
    if released:
        logging.getLogger("bq.cli").info(
            "restart: released %d stale claim(s); accepted results retained", released
        )
    serve(service, args.host, args.port)
    return 0


def cmd_submit(args: argparse.Namespace) -> int:
    client = Client(args.url)
    print(json.dumps(client.create_batch(args.batch), indent=2))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    client = Client(args.url)
    print(json.dumps(client.get_batch(args.batch), indent=2))
    return 0


def cmd_shards(args: argparse.Namespace) -> int:
    client = Client(args.url)
    offset = 0
    while True:
        page = client.list_shards(args.batch, offset=offset, limit=args.page)
        for shard in page["shards"]:
            print(
                f"seq={shard['seq']:4d} state={shard['state']:8s} "
                f"attempts={shard['attempts']} shard={shard['payload'].get('shard_id')}"
            )
        offset += len(page["shards"])
        if offset >= page["total"]:
            break
    return 0


def cmd_health(args: argparse.Namespace) -> int:
    client = Client(args.url)
    print(json.dumps(client.health(), indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="bq", description="Persistent build queue")
    parser.add_argument("--log-level", default="WARNING")
    sub = parser.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the queue server")
    s.add_argument("--store", choices=["sqlite", "file"], default="sqlite")
    s.add_argument("--db", default="./run/queue.sqlite3",
                   help="SQLite file path or file-store directory")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8088)
    s.add_argument("--capacity", type=int, default=4,
                   help="shared in-flight cap for plan + shard claims")
    s.add_argument("--lease", type=float, default=15.0,
                   help="lease duration in seconds")
    s.add_argument("--max-body-bytes", type=int, default=8 * 1024 * 1024)
    s.add_argument("--log-level", default="INFO")
    s.set_defaults(func=cmd_serve)

    def add_url(p):
        p.add_argument("--url", default="http://127.0.0.1:8088")

    p = sub.add_parser("submit", help="create a batch")
    add_url(p)
    p.add_argument("--batch", required=True)
    p.set_defaults(func=cmd_submit)

    p = sub.add_parser("status", help="show batch status")
    add_url(p)
    p.add_argument("--batch", required=True)
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("shards", help="list shard results")
    add_url(p)
    p.add_argument("--batch", required=True)
    p.add_argument("--page", type=int, default=100)
    p.set_defaults(func=cmd_shards)

    p = sub.add_parser("health", help="server health and counters")
    add_url(p)
    p.set_defaults(func=cmd_health)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
