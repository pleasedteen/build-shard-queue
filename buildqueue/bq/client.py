"""Minimal JSON HTTP client used by the bundled workers and tests.

Only the Python standard library is required.  Connection failures and
HTTP 503/502 responses are retried with capped exponential backoff,
which makes worker processes survive a server restart.
"""

from __future__ import annotations

import json
import random
import time
import urllib.error
import urllib.request
from typing import Any, Optional


class APIError(RuntimeError):
    def __init__(self, status: int, payload: dict[str, Any]):
        self.status = status
        self.payload = payload
        super().__init__(f"HTTP {status}: {payload.get('error')} - {payload.get('message')}")


class Client:
    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 30.0,
        retry_seconds: float = 12.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.retry_seconds = retry_seconds

    # ------------------------------------------------------------------ #
    def _request(
        self,
        method: str,
        path: str,
        body: Optional[dict[str, Any]] = None,
        token: Optional[str] = None,
        *,
        allow_204: bool = False,
    ) -> Optional[dict[str, Any]]:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if token:
            headers["X-Task-Token"] = token

        deadline = time.monotonic() + self.retry_seconds
        attempt = 0
        while True:
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    raw = resp.read()
                    if not raw:
                        return None
                    return json.loads(raw.decode("utf-8"))
            except urllib.error.HTTPError as exc:
                if exc.code in (502, 503) and time.monotonic() < deadline:
                    pass  # retry
                else:
                    try:
                        payload = json.loads(exc.read().decode("utf-8"))
                    except Exception:
                        payload = {"error": "http_error", "message": str(exc)}
                    if allow_204 and exc.code == 204:
                        return None
                    raise APIError(exc.code, payload) from exc
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                if time.monotonic() >= deadline:
                    raise
            attempt += 1
            delay = min(2.0, 0.1 * (2**attempt)) + random.uniform(0, 0.05)
            time.sleep(delay)

    # ------------------------------------------------------------------ #
    def health(self) -> dict[str, Any]:
        return self._request("GET", "/healthz")

    def create_batch(self, batch_id: str) -> dict[str, Any]:
        return self._request("POST", "/batches", {"batch_id": batch_id})

    def get_batch(self, batch_id: str) -> dict[str, Any]:
        return self._request("GET", f"/batches/{batch_id}")

    def manifest_progress(self, batch_id: str) -> dict[str, Any]:
        return self._request("GET", f"/batches/{batch_id}/manifest/progress")

    def append_manifest(
        self,
        batch_id: str,
        token: str,
        shards: list[dict[str, Any]],
        start_seq: int,
        source: Optional[str] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"start_seq": start_seq, "shards": shards}
        if source is not None:
            body["source"] = source
        return self._request(
            "POST",
            f"/batches/{batch_id}/manifest/chunks",
            body,
            token=token,
        )

    def complete_manifest(
        self,
        batch_id: str,
        token: str,
        source: Optional[str] = None,
        declared_count: Optional[int] = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if source is not None:
            body["source"] = source
        if declared_count is not None:
            body["total_shards"] = declared_count
        return self._request(
            "POST", f"/batches/{batch_id}/manifest/complete", body, token=token
        )

    def fail_batch(self, batch_id: str, token: str, reason: str) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/batches/{batch_id}/fail",
            {"reason": reason},
            token=token,
        )

    def claim(
        self,
        worker: str,
        *,
        kind: Optional[str] = None,
        wait: float = 10.0,
    ) -> Optional[dict[str, Any]]:
        """Long-poll claim. Returns ``{"task": ..., "token": ...}`` or None."""
        return self._request(
            "POST",
            f"/claim?wait={wait}",
            {"worker": worker, "kind": kind},
            allow_204=True,
        )

    def renew(self, task_id: str, token: str) -> dict[str, Any]:
        return self._request("POST", f"/tasks/{task_id}/renew", {}, token=token)

    def get_task(self, task_id: str) -> dict[str, Any]:
        return self._request("GET", f"/tasks/{task_id}")

    def submit_shard(
        self, task_id: str, token: str, status: str, detail: dict[str, Any]
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/tasks/{task_id}/shard-result",
            {"status": status, "detail": detail},
            token=token,
        )

    def list_shards(
        self, batch_id: str, offset: int = 0, limit: int = 100
    ) -> dict[str, Any]:
        return self._request(
            "GET", f"/batches/{batch_id}/shards?offset={offset}&limit={limit}"
        )
