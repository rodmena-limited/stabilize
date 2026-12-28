"""The stop event of the processor whose thread is running, so a wait for a pooled connection can end."""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from stabilize.persistence.connect_errors import explained

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from contextlib import AbstractContextManager

SLICE_SECONDS = 5.0
STOPPING_WAIT_SECONDS = 1.0
SAVES_AFTER_STOP_SECONDS = 5.0
DEFAULT_POOL_TIMEOUT_SECONDS = 30.0


class StopEvent(threading.Event):
    """A processor's stop event, with the moment until which its handlers may repeat a refused save once it is set."""

    def __init__(self) -> None:
        super().__init__()
        self.deadline: float | None = None

    def stop_within(self, seconds: float | None) -> None:
        """Set the event. A refused save is repeated for *seconds* more, and for five seconds at most."""
        left = SAVES_AFTER_STOP_SECONDS if seconds is None else min(seconds, SAVES_AFTER_STOP_SECONDS)
        self.deadline = time.monotonic() + left
        self.set()

    def clear(self) -> None:
        self.deadline = None
        super().clear()


_stop: ContextVar[threading.Event | None] = ContextVar("stabilize_processor_stop", default=None)


def current_stop() -> threading.Event | None:
    return _stop.get()


def bound_to(event: threading.Event, target: Callable[..., Any]) -> Callable[..., Any]:
    """*target*, run with *event* as the stop event its borrows watch."""

    def run(*args: Any, **kwargs: Any) -> Any:
        token = _stop.set(event)
        try:
            return target(*args, **kwargs)
        finally:
            _stop.reset(token)

    return run


def acquire(pool: Any) -> AbstractContextManager[Any]:
    """A pooled connection. On a processor's own threads the wait is cut short once that processor is stopping.

    A wait that times out names the reason of the last failed attempt to connect.
    """
    return _watched(pool, _stop.get())


@contextmanager
def _watched(pool: Any, stop: threading.Event | None) -> Iterator[Any]:
    from psycopg_pool import PoolTimeout

    total = float(getattr(pool, "timeout", DEFAULT_POOL_TIMEOUT_SECONDS) or DEFAULT_POOL_TIMEOUT_SECONDS)
    deadline = time.monotonic() + total
    while True:
        stopping = stop is not None and stop.is_set()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PoolTimeout(explained(pool, f"couldn't get a connection after {total:.2f} sec"))
        slice_seconds = STOPPING_WAIT_SECONDS if stopping else SLICE_SECONDS
        borrowed = pool.connection(timeout=remaining if stop is None else min(slice_seconds, remaining))
        try:
            conn = borrowed.__enter__()
        except PoolTimeout as timed_out:
            if stopping:
                raise PoolTimeout(explained(pool, str(timed_out))) from timed_out
            continue
        break
    try:
        yield conn
    except BaseException as error:
        if not borrowed.__exit__(type(error), error, error.__traceback__):
            raise
    else:
        borrowed.__exit__(None, None, None)
