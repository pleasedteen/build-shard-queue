"""Queue service: wraps a storage driver with configuration and a clock.

This is the single object the HTTP layer talks to.  All concurrency and
durability semantics live in the driver; the service only owns the
tunables (in-flight capacity, lease length, maximum request size) and
time.
"""

from __future__ import annotations

from typing import Any, Callable, Optional

from .storage import Driver, system_clock


class QueueService:
    def __init__(
        self,
        driver: Driver,
        *,
        capacity: int = 4,
        lease_seconds: float = 15.0,
        max_body_bytes: int = 8 * 1024 * 1024,
        clock: Optional[Callable[[], float]] = None,
    ):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        self.driver = driver
        self.capacity = int(capacity)
        self.lease_seconds = float(lease_seconds)
        self.max_body_bytes = int(max_body_bytes)
        self._clock = clock or system_clock

    @property
    def now(self) -> float:
        return self._clock()

    def reset_claims_on_startup(self) -> int:
        return self.driver.reset_claims_on_startup()

    def create_batch(self, batch_id: str) -> dict[str, Any]:
        return self.driver.create_batch(batch_id, self.now)

    def get_batch(self, batch_id: str) -> dict[str, Any]:
        return self.driver.get_batch(batch_id)

    def claim_task(self, worker: str, kind: Optional[str] = None) -> Optional[dict[str, Any]]:
        return self.driver.claim_task(
            self.capacity, self.lease_seconds, worker, self.now, kind=kind
        )

    def renew_task(self, task_id: str, token: str) -> dict[str, Any]:
        return self.driver.renew_task(task_id, token, self.lease_seconds, self.now)

    def get_task(self, task_id: str) -> dict[str, Any]:
        return self.driver.get_task(task_id)

    def add_manifest_chunk(
        self, batch_id: str, token: str, body: dict[str, Any]
    ) -> dict[str, Any]:
        return self.driver.add_manifest_chunk(batch_id, token, body, self.now)

    def complete_manifest(
        self,
        batch_id: str,
        token: str,
        source: Optional[str] = None,
        declared_count: Optional[int] = None,
    ) -> dict[str, Any]:
        return self.driver.complete_manifest(
            batch_id, token, self.now,
            source=source, declared_count=declared_count,
        )

    def fail_batch(self, batch_id: str, token: str, reason: str) -> dict[str, Any]:
        return self.driver.fail_batch(batch_id, token, reason, self.now)

    def manifest_progress(self, batch_id: str) -> dict[str, Any]:
        return self.driver.get_manifest_progress(batch_id)

    def submit_shard(
        self, task_id: str, token: str, status: str, detail: dict[str, Any]
    ) -> dict[str, Any]:
        return self.driver.submit_shard(task_id, token, status, detail, self.now)

    def list_shards(self, batch_id: str, offset: int, limit: int) -> dict[str, Any]:
        return self.driver.list_shards(batch_id, offset, limit)

    def stats(self) -> dict[str, Any]:
        return self.driver.stats(self.now)

    def close(self) -> None:
        self.driver.close()
