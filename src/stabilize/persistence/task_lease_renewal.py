"""Keeps the leases a TaskLeaseManager holds from expiring while their tasks run."""

from __future__ import annotations

import logging
import threading
from typing import TYPE_CHECKING

from stabilize import metrics

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)


class LeaseRenewer:
    """One daemon thread per manager that extends each held lease every third of the TTL.

    Args:
        renew: Extends one lease and returns False when this owner no longer holds it.
        ttl_seconds: The lease TTL the interval is derived from.
        owner: The owner name, for the thread name and log lines.
    """

    def __init__(self, renew: Callable[[str], bool], ttl_seconds: float, owner: str) -> None:
        self._renew = renew
        self._interval = max(0.05, ttl_seconds / 3.0)
        self._owner = owner
        self._held: set[str] = set()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def hold(self, task_id: str) -> None:
        with self._lock:
            self._held.add(task_id)
            if self._thread is None and not self._stop.is_set():
                self._thread = threading.Thread(target=self._run, name=f"stabilize-lease-{self._owner}", daemon=True)
                self._thread.start()

    def drop(self, task_id: str) -> None:
        with self._lock:
            self._held.discard(task_id)

    def held(self) -> frozenset[str]:
        with self._lock:
            return frozenset(self._held)

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            thread, self._thread = self._thread, None
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=self._interval + 5.0)

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            for task_id in sorted(self.held()):
                if self._stop.is_set():
                    return
                try:
                    kept = self._renew(task_id)
                except Exception:
                    logger.warning("Could not renew the lease of task %s; it is tried again", task_id, exc_info=True)
                    continue
                if kept or task_id not in self.held():
                    continue
                self.drop(task_id)
                metrics.increment("stabilize.task_lease.lost")
                logger.error(
                    "The lease of task %s is no longer held by %s while the task is still running; "
                    "another worker may run it",
                    task_id,
                    self._owner,
                )
