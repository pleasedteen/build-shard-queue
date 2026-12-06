"""Storage driver abstraction.

Two concrete drivers implement the same transactional interface:

* :mod:`bq.sqlite_store` -- WAL-mode SQLite (recommended default)
* :mod:`bq.file_store`    -- plain local files with ``fcntl`` locks

The service layer never touches SQL or files directly, which keeps the
two persistence modes behaviourally identical.  A pluggable clock makes
lease expiry deterministic in tests.
"""

from __future__ import annotations

import abc
import time
from typing import Any, Callable, Optional

# Task kinds.
PLAN = "plan"
SHARD = "shard"

# Task lifecycle states.
PENDING = "pending"     # waiting to be claimed
CLAIMED = "claimed"     # a worker holds an active lease
DONE = "done"           # terminal, accepted result stored
FAILED = "failed"       # terminal for plan tasks / batch abort

# Batch lifecycle states.
B_PLANNING = "planning"       # manifest not fully accepted yet
B_VALIDATING = "validating"   # manifest accepted, shards in flight / pending
B_COMPLETED = "completed"     # every shard validated (or empty manifest)
B_FAILED = "failed"           # planning reported failure

# seq value used by the planning task (shard seq values are >= 0).
PLAN_SEQ = -1


class Driver(abc.ABC):
    """All methods are atomic with respect to other driver calls.

    Manifest *source*: a streaming plan may carry a ``source`` digest
    identifying the exact manifest the worker is about to stream (see
    :func:`manifest_source`).  The batch remembers the digest that
    produced its staged/accepted manifest.  A chunk or completion whose
    digest differs from the remembered one starts a new manifest
    generation: shard tasks staged for the previous version are
    discarded before the new prefix is appended, the batch stays in
    ``planning`` and shards therefore remain unclaimable until the new
    manifest is fully accepted.  Uploads with the same digest (or
    without one, for backwards compatibility) resume from the accepted
    prefix and only fill missing chunks.
    """

    # -- lifecycle -------------------------------------------------------
    @abc.abstractmethod
    def reset_claims_on_startup(self) -> int:
        """Drop every surviving lease after a service restart.

        Previously *claimed* tasks return to ``pending``; accepted
        planning manifests and shard results are untouched.  Returns the
        number of tasks released.
        """

    # -- batches ---------------------------------------------------------
    @abc.abstractmethod
    def create_batch(self, batch_id: str, now: float) -> dict[str, Any]:
        """Create a batch plus its initial planning task (pending)."""

    @abc.abstractmethod
    def get_batch(self, batch_id: str) -> dict[str, Any]:
        """Return the batch row or raise :class:`NotFound`."""

    # -- task claiming ---------------------------------------------------
    @abc.abstractmethod
    def claim_task(
        self,
        capacity: int,
        lease_seconds: float,
        worker: str,
        now: float,
        kind: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        """Atomically expire stale leases, respect the shared in-flight
        capacity and claim the oldest eligible pending task.

        Returns the task dict (including ``token``) or ``None`` when no
        slot / task is available.
        """

    @abc.abstractmethod
    def renew_task(
        self,
        task_id: str,
        token: str,
        lease_seconds: float,
        now: float,
    ) -> dict[str, Any]:
        """Extend a live lease; raise :class:`LeaseLost` if it expired."""

    @abc.abstractmethod
    def get_task(self, task_id: str) -> dict[str, Any]:
        """Return the task row or raise :class:`NotFound`."""

    # -- planning: streaming manifest -----------------------------------
    @abc.abstractmethod
    def add_manifest_chunk(
        self,
        batch_id: str,
        token: str,
        shards: list[dict[str, Any]],
        now: float,
    ) -> dict[str, Any]:
        """Append an enumerated shard prefix to the manifest.

        Rejected unless the planning claim is still live.  Idempotent for
        identical already-accepted sequences.  Returns the current
        progress ``{"accepted": n, "next_seq": n}``.
        """

    @abc.abstractmethod
    def complete_manifest(
        self,
        batch_id: str,
        token: str,
        now: float,
        source: Optional[str] = None,
        declared_count: Optional[int] = None,
    ) -> dict[str, Any]:
        """Accept the full manifest and materialize pending shard tasks.

        An empty manifest completes the batch immediately.  Otherwise the
        batch moves to ``validating`` and the planning task terminates.
        The claimed manifest generation is committed as the batch's
        authoritative one.

        A shortened re-planning manifest is accepted the same way: the
        batch leaves ``planning`` only after the whole (shorter) manifest
        is accepted, and the leftover shard tasks are discarded atomically
        — shards of the superseded generation are never claimable.

        ``declared_count`` is the plan length the claimant read; when
        given it must equal the staged shard count, so a half-uploaded
        manifest can never be accepted as complete.
        """

    @abc.abstractmethod
    def fail_batch(
        self,
        batch_id: str,
        token: str,
        reason: str,
        now: float,
    ) -> dict[str, Any]:
        """Planning worker reports it cannot produce a manifest."""

    @abc.abstractmethod
    def get_manifest_progress(self, batch_id: str) -> dict[str, Any]:
        """Return ``{"accepted": n, "next_seq": n, "source": <digest|None>}``.

        ``source`` is the digest of the manifest generation the accepted
        prefix belongs to; a planner compares it with its own digest to
        decide between resuming and starting a new version at seq 0.
        """

    # -- shard validation ------------------------------------------------
    @abc.abstractmethod
    def submit_shard(
        self,
        task_id: str,
        token: str,
        status: str,
        detail: dict[str, Any],
        now: float,
    ) -> dict[str, Any]:
        """Accept a shard receipt only while the claim is still live.

        Completes the batch when this was the last outstanding shard.
        """

    # -- queries ---------------------------------------------------------
    @abc.abstractmethod
    def list_shards(
        self, batch_id: str, offset: int, limit: int
    ) -> dict[str, Any]:
        """Paginated shard view so large manifests never load wholesale."""

    @abc.abstractmethod
    def stats(self, now: float) -> dict[str, Any]:
        """Counters used by the health/metrics endpoint."""

    @abc.abstractmethod
    def close(self) -> None:
        """Release any handles."""


Clock = Callable[[], float]


def shard_identity(shard: dict[str, Any]) -> str:
    """Canonical identity of one manifest entry.

    The fields that decide what a validator does are hashed: the shard
    id, the payload file, its size and its expected checksum.  Anything
    that changes either identity or validated content therefore changes
    the digest, which is what tells the server a manifest was revised.
    Each field is length-prefixed and carries an explicit presence
    marker so an absent field differs from an explicitly empty one and
    a value containing the separator cannot collide with another split.
    """
    parts: list[str] = []
    for key in ("shard_id", "file", "size", "checksum"):
        if key in shard:
            value = str(shard[key])
            parts.append(f"{len(value)}:{value}")
        else:
            parts.append("-")
    return "|".join(parts)


def manifest_digest(count: int, identities: Any) -> str:
    """Digest over the plan length plus the ordered shard identities.

    Streaming-friendly: callers may pass an iterator of identity strings
    so a large manifest never has to be materialized.  Two runs reading
    the same plan document produce the same digest and may resume each
    other's accepted prefix; a re-generated (changed or shortened) plan
    yields a different digest, so the server discards the stale prefix
    instead of mixing versions.
    """
    import hashlib

    digest = hashlib.sha256()
    digest.update(str(count).encode("ascii"))
    for identity in identities:
        digest.update(b"\x00")
        digest.update(str(identity).encode("utf-8"))
    return digest.hexdigest()[:32]


def manifest_source(shards: list[dict[str, Any]]) -> str:
    """Digest of a complete plan document (list of shard dicts)."""
    return manifest_digest(len(shards), (shard_identity(s) for s in shards))


EMPTY_MANIFEST_SOURCE = manifest_digest(0, ())


def system_clock() -> float:
    return time.time()
