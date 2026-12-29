"""How long a delivery that finds its task busy stays away: a short time at first, doubled up to a cap."""

from __future__ import annotations

import threading
import time
from datetime import timedelta

FIRST_WAIT_SECONDS = 0.25
LEAST_WAIT_SECONDS = 0.05
KEPT_ENTRIES = 1024


class TurnDelays:
    """The waits this process has given for each busy task.

    Args:
        longest: The longest wait.
    """

    def __init__(self, longest: timedelta) -> None:
        self._longest = max(FIRST_WAIT_SECONDS, longest.total_seconds())
        self._given: dict[str, tuple[int, float]] = {}
        self._lock = threading.Lock()

    def next(self, task_id: str, free_in: float | None = None) -> timedelta:
        """The next wait for *task_id*, no longer than *free_in* seconds when the caller knows when it is free."""
        now = time.monotonic()
        with self._lock:
            count, given_at = self._given.get(task_id, (0, now))
            if now - given_at > 4 * self._longest:
                count = 0
            if len(self._given) >= KEPT_ENTRIES:
                self._given = {k: v for k, v in self._given.items() if now - v[1] <= 4 * self._longest}
            self._given[task_id] = (count + 1, now)
        wait = min(self._longest, FIRST_WAIT_SECONDS * float(2 ** min(count, 16)))
        if free_in is not None:
            wait = min(wait, free_in + LEAST_WAIT_SECONDS)
        return timedelta(seconds=max(LEAST_WAIT_SECONDS, wait))

    def forget(self, task_id: str) -> None:
        with self._lock:
            self._given.pop(task_id, None)
