"""How long the delivery handled on this thread may repeat a save that an unavailable store refused."""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING

from stabilize.errors.store_errors import is_store_unavailable
from stabilize.events.txn_scope import held_snapshot, restore_held
from stabilize.persistence.stop_signal import current_stop

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

logger = logging.getLogger(__name__)

FIRST_PAUSE_SECONDS = 0.05
LONGEST_PAUSE_SECONDS = 2.0


class SaveWindow:
    """The time left on a message's queue lock, moved on by each renewal and cut short by a stopping processor.

    Args:
        lock_seconds: How long the queue locks a message; None when the queue has no such lock, and then the
            window is closed from the start.
        ends_at: The ``time.monotonic()`` moment the caller of a synchronous drain wants it to end, if any.
    """

    def __init__(self, lock_seconds: float | None, ends_at: float | None = None) -> None:
        now = time.monotonic()
        self._lock_seconds = lock_seconds or 0.0
        self._lock_ends = now + self._lock_seconds
        self._ends_at = ends_at

    def renewed(self, asked_at: float) -> None:
        """Record that a renewal asked for at *asked_at* reached the queue."""
        self._lock_ends = asked_at + self._lock_seconds

    def seconds_left(self, failed_at: float) -> float:
        """Seconds that a save whose first failure was at *failed_at* may go on being repeated."""
        ends = min(self._lock_ends, failed_at + self._lock_seconds)
        if self._ends_at is not None:
            ends = min(ends, self._ends_at)
        stop = current_stop()
        if stop is not None and stop.is_set():
            deadline = getattr(stop, "deadline", None)
            if deadline is not None:
                ends = min(ends, float(deadline))
        return max(0.0, ends - time.monotonic())


_window: ContextVar[SaveWindow | None] = ContextVar("stabilize_save_window", default=None)


@contextmanager
def save_window(window: SaveWindow) -> Iterator[None]:
    token = _window.set(window)
    try:
        yield
    finally:
        _window.reset(token)


def keep_saving(save: Callable[[], None], what: str) -> None:
    """Call *save* until it returns, fails for a reason of its own, or the window of this delivery closes.

    *save* must read the rows it stores. Events it held for a failed attempt are dropped before the next one.
    """
    window = _window.get()
    held = held_snapshot()
    failed_at: float | None = None
    pause = FIRST_PAUSE_SECONDS
    while True:
        try:
            save()
        except Exception as error:
            if window is None or not is_store_unavailable(error):
                raise
            if failed_at is None:
                failed_at = time.monotonic()
            left = window.seconds_left(failed_at)
            if left <= 0:
                raise
            logger.warning("The store is unavailable while %s; trying again for up to %.1f s: %s", what, left, error)
        else:
            return
        _pause(min(pause, left))
        restore_held(held)
        pause = min(pause * 2, LONGEST_PAUSE_SECONDS)


def _pause(seconds: float) -> None:
    stop = current_stop()
    if stop is None or stop.is_set():
        time.sleep(seconds)
    else:
        stop.wait(seconds)
