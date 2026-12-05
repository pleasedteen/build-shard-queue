"""Shared worker machinery: lease heartbeat and claim loop."""

from __future__ import annotations

import logging
import threading
from typing import Optional

from .client import APIError, Client


class Heartbeat(threading.Thread):
    """Renews a task lease on a fixed cadence until stopped.

    Renewal interval defaults to 1/3 of the server lease (the server
    returns the expiry so we adapt automatically).  A failed renewal
    marks the lease lost; the worker notices via :meth:`lost`.
    """

    def __init__(
        self,
        client: Client,
        task_id: str,
        token: str,
        lease_seconds: float,
        *,
        stop_event: Optional[threading.Event] = None,
    ):
        super().__init__(name=f"heartbeat-{task_id[:8]}", daemon=True)
        self.client = client
        self.task_id = task_id
        self.token = token
        self.interval = max(0.5, lease_seconds / 3.0)
        self.stop_event = stop_event or threading.Event()
        self._lost = threading.Event()
        self._error: Optional[Exception] = None

    @property
    def lost(self) -> bool:
        return self._lost.is_set()

    @property
    def error(self) -> Optional[Exception]:
        return self._error

    def run(self) -> None:
        while not self.stop_event.wait(self.interval):
            try:
                self.client.renew(self.task_id, self.token)
            except APIError as exc:
                self._error = exc
                self._lost.set()
                return
            except Exception as exc:  # network blip: retry next round
                logging.getLogger("bq.heartbeat").debug("renew blip: %s", exc)

    def stop(self) -> None:
        self.stop_event.set()


def is_lease_lost(exc: Exception) -> bool:
    return isinstance(exc, APIError) and exc.payload.get("error") == "lease_lost"


def install_signal_handlers(stop_event: threading.Event) -> None:
    import signal

    def _handler(_signum, _frame):
        logging.getLogger("bq.worker").info("stop signal received")
        stop_event.set()

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)


def sleep_interruptibly(stop_event: threading.Event, seconds: float) -> bool:
    """Sleep but return early on shutdown. Returns True if stopped."""
    return stop_event.wait(seconds)
