"""HTTP API built on the standard-library threaded server.

Endpoints (all JSON except where noted):

| Method | Path                                       | Purpose                          |
|--------|--------------------------------------------|----------------------------------|
| GET    | /healthz                                   | liveness + counters              |
| POST   | /batches                                   | create a batch                   |
| GET    | /batches/{id}                              | batch status                     |
| POST   | /batches/{id}/manifest/chunks              | append a manifest chunk          |
| POST   | /batches/{id}/manifest/complete            | accept whole manifest            |
| POST   | /batches/{id}/fail                         | planner reports failure          |
| GET    | /batches/{id}/manifest/progress            | accepted prefix length (resume)  |
| GET    | /batches/{id}/shards?offset=0&limit=100    | paginated shard results          |
| POST   | /claim?wait=20&kind=plan|shard             | long-poll claim (204 if empty)   |
| POST   | /tasks/{id}/renew                          | extend the lease                 |
| GET    | /tasks/{id}                                | task detail                      |
| POST   | /tasks/{id}/shard-result                   | validator receipt                |

Mutating planner/shard calls require ``X-Task-Token`` (the token
returned at claim time).  Receipts whose claim has expired are rejected
with ``409 lease_lost``.
"""

from __future__ import annotations

import json
import logging
import re
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from .errors import QueueError
from .service import QueueService

MAX_LONG_POLL = 25.0
_DEFAULT_PAGE = 100
_MAX_PAGE = 1000

log = logging.getLogger("bq.server")


def _json_response(handler: BaseHTTPRequestHandler, status: int, payload: Any) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


class QueueHTTPHandler(BaseHTTPRequestHandler):
    server_version = "buildqueue/1.0"

    # silence the noisy default stderr accessor; we log selectively
    def log_message(self, fmt: str, *args: Any) -> None:
        log.debug("%s - %s", self.address_string(), fmt % args)

    # ------------------------------------------------------------------ #
    # plumbing
    # ------------------------------------------------------------------ #
    @property
    def service(self) -> QueueService:
        return self.server.service  # type: ignore[attr-defined]

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > self.service.max_body_bytes:
            from .errors import InvalidRequest

            raise InvalidRequest(
                f"request body {length} bytes exceeds limit "
                f"{self.service.max_body_bytes}"
            )
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            from .errors import InvalidRequest

            raise InvalidRequest(f"invalid JSON body: {exc}") from exc
        if not isinstance(body, dict):
            from .errors import InvalidRequest

            raise InvalidRequest("JSON body must be an object")
        return body

    def _token(self) -> str:
        token = self.headers.get("X-Task-Token", "").strip()
        if not token:
            from .errors import InvalidRequest

            raise InvalidRequest("missing X-Task-Token header")
        return token

    def _query(self) -> dict[str, list[str]]:
        return parse_qs(urlparse(self.path).query)

    # ------------------------------------------------------------------ #
    # routing
    # ------------------------------------------------------------------ #
    def do_GET(self) -> None:  # noqa: N802 - http handler API
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    _ROUTES = [
        ("GET", re.compile(r"^/healthz$"), "health"),
        ("POST", re.compile(r"^/batches$"), "create_batch"),
        ("GET", re.compile(r"^/batches/(?P<batch_id>[^/]+)$"), "get_batch"),
        (
            "POST",
            re.compile(r"^/batches/(?P<batch_id>[^/]+)/manifest/chunks$"),
            "manifest_chunk",
        ),
        (
            "POST",
            re.compile(r"^/batches/(?P<batch_id>[^/]+)/manifest/complete$"),
            "manifest_complete",
        ),
        ("POST", re.compile(r"^/batches/(?P<batch_id>[^/]+)/fail$"), "batch_fail"),
        (
            "GET",
            re.compile(r"^/batches/(?P<batch_id>[^/]+)/manifest/progress$"),
            "manifest_progress",
        ),
        (
            "GET",
            re.compile(r"^/batches/(?P<batch_id>[^/]+)/shards$"),
            "list_shards",
        ),
        ("POST", re.compile(r"^/claim$"), "claim"),
        ("POST", re.compile(r"^/tasks/(?P<task_id>[^/]+)/renew$"), "renew"),
        ("GET", re.compile(r"^/tasks/(?P<task_id>[^/]+)$"), "get_task"),
        (
            "POST",
            re.compile(r"^/tasks/(?P<task_id>[^/]+)/shard-result$"),
            "shard_result",
        ),
    ]

    def _dispatch(self, method: str) -> None:
        try:
            path = urlparse(self.path).path
            for verb, pattern, action in self._ROUTES:
                if verb != method:
                    continue
                match = pattern.match(path)
                if match:
                    getattr(self, f"_op_{action}")(match.groupdict())
                    return
            _json_response(
                self, 404, {"error": "not_found", "message": f"no route for {method} {path}"}
            )
        except QueueError as exc:
            _json_response(
                self,
                exc.status,
                {"error": exc.code, "message": str(exc), "details": exc.details},
            )
        except Exception:  # pragma: no cover - defensive
            log.exception("unhandled error")
            _json_response(
                self, 500, {"error": "internal_error", "message": "unexpected server error"}
            )

    # ------------------------------------------------------------------ #
    # operations
    # ------------------------------------------------------------------ #
    def _op_health(self, _: dict[str, str]) -> None:
        svc = self.service
        _json_response(
            self,
            200,
            {
                "status": "ok",
                "capacity": svc.capacity,
                "lease_seconds": svc.lease_seconds,
                "stats": svc.stats(),
            },
        )

    def _op_create_batch(self, _: dict[str, str]) -> None:
        body = self._read_json()
        batch_id = body.get("batch_id")
        if not isinstance(batch_id, str) or not batch_id.strip():
            from .errors import InvalidRequest

            raise InvalidRequest("batch_id (non-empty string) is required")
        _json_response(self, 201, self.service.create_batch(batch_id.strip()))

    def _op_get_batch(self, args: dict[str, str]) -> None:
        _json_response(self, 200, self.service.get_batch(args["batch_id"]))

    def _op_manifest_chunk(self, args: dict[str, str]) -> None:
        body = self._read_json()
        result = self.service.add_manifest_chunk(
            args["batch_id"], self._token(), body
        )
        _json_response(self, 200, result)

    def _op_manifest_complete(self, args: dict[str, str]) -> None:
        body = self._read_json()
        source = body.get("source")
        if source is not None and (
            not isinstance(source, str) or not source.strip()
        ):
            from .errors import InvalidRequest

            raise InvalidRequest("source must be a non-empty string when given")
        declared = body.get("total_shards")
        if declared is not None and (
            not isinstance(declared, int) or isinstance(declared, bool)
            or declared < 0
        ):
            from .errors import InvalidRequest

            raise InvalidRequest("total_shards must be a non-negative integer")
        batch = self.service.complete_manifest(
            args["batch_id"], self._token(), source=source,
            declared_count=declared,
        )
        _json_response(self, 200, {"batch": batch})

    def _op_batch_fail(self, args: dict[str, str]) -> None:
        body = self._read_json()
        reason = str(body.get("reason", "planning failed"))[:1000]
        _json_response(
            self,
            200,
            self.service.fail_batch(args["batch_id"], self._token(), reason),
        )

    def _op_manifest_progress(self, args: dict[str, str]) -> None:
        _json_response(self, 200, self.service.manifest_progress(args["batch_id"]))

    def _op_list_shards(self, args: dict[str, str]) -> None:
        q = self._query()
        try:
            offset = max(0, int(q.get("offset", ["0"])[0]))
            limit = min(_MAX_PAGE, max(1, int(q.get("limit", [str(_DEFAULT_PAGE)])[0])))
        except ValueError:
            from .errors import InvalidRequest

            raise InvalidRequest("offset/limit must be integers") from None
        _json_response(
            self, 200, self.service.list_shards(args["batch_id"], offset, limit)
        )

    def _op_claim(self, _: dict[str, str]) -> None:
        body = self._read_json()
        worker = str(body.get("worker") or self.headers.get("X-Worker-Id") or "worker")
        kind = body.get("kind")
        q = self._query()
        try:
            wait = min(MAX_LONG_POLL, max(0.0, float(q.get("wait", ["0"])[0])))
        except ValueError:
            from .errors import InvalidRequest

            raise InvalidRequest("wait must be a number") from None
        if kind not in (None, "plan", "shard"):
            from .errors import InvalidRequest

            raise InvalidRequest("kind must be 'plan' or 'shard'")

        svc = self.service
        task = svc.claim_task(worker, kind=kind)
        deadline = svc.now + wait
        # long poll: wake every 0.25s or when the server is shutting down
        while task is None and svc.now < deadline and not self.server.shutting_down:
            with self.server.poll_cv:
                self.server.poll_cv.wait(0.25)
            task = svc.claim_task(worker, kind=kind)
        if task is None:
            self.send_response(204)
            self.end_headers()
            return
        _json_response(self, 200, {"task": task, "token": task["claim_token"]})

    def _op_renew(self, args: dict[str, str]) -> None:
        task = self.service.renew_task(args["task_id"], self._token())
        _json_response(self, 200, {"task": task})

    def _op_get_task(self, args: dict[str, str]) -> None:
        _json_response(self, 200, {"task": self.service.get_task(args["task_id"])})

    def _op_shard_result(self, args: dict[str, str]) -> None:
        body = self._read_json()
        status = body.get("status")
        if status not in ("done", "failed"):
            from .errors import InvalidRequest

            raise InvalidRequest("status must be 'done' or 'failed'")
        detail = body.get("detail")
        if detail is None:
            detail = {}
        if not isinstance(detail, dict):
            from .errors import InvalidRequest

            raise InvalidRequest("detail must be an object")
        task = self.service.submit_shard(
            args["task_id"], self._token(), status, detail
        )
        # a newly available task may now fit the capacity budget
        with self.server.poll_cv:
            self.server.poll_cv.notify_all()
        _json_response(self, 200, {"task": task})


class QueueHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        address: tuple[str, int],
        service: QueueService,
        shutdown_event: Optional[threading.Event] = None,
    ):
        super().__init__(address, QueueHTTPHandler)
        self.service = service
        self.shutting_down = False
        self.poll_cv = threading.Condition()
        self._shutdown_event = shutdown_event or threading.Event()

    def begin_shutdown(self) -> None:
        self.shutting_down = True
        with self.poll_cv:
            self.poll_cv.notify_all()


def build_server(
    service: QueueService, host: str, port: int
) -> QueueHTTPServer:
    server = QueueHTTPServer((host, port), service)

    def _signal(_signum: int, _frame: Any) -> None:
        # shutdown() cannot be called from the thread running serve_forever
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _signal)
    signal.signal(signal.SIGINT, _signal)
    return server


def serve(service: QueueService, host: str, port: int) -> None:
    server = build_server(service, host, port)
    log.info(
        "build queue listening on http://%s:%d (capacity=%d, lease=%.1fs)",
        host,
        port,
        service.capacity,
        service.lease_seconds,
    )
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.begin_shutdown()
        server.server_close()
        service.close()
        log.info("server stopped")
