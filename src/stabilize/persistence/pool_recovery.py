"""Connection attempts of a pool while PostgreSQL is away."""

from __future__ import annotations

import functools
import math
from collections import deque
from contextlib import suppress
from typing import Any

DEFAULT_RECONNECT_TIMEOUT = 10.0

_BORROW_SECONDS = 0.01


def validate_reconnect_timeout(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < math.inf:
        raise ValueError(f"reconnect_timeout must be a positive finite number of seconds, not {value!r}")


@functools.cache
def counting_pool_class(base: Any) -> type[Any]:
    """The pool class *base* with the callers that wait for a connection in ``stabilize_callers``.

    The ``requests_waiting`` of psycopg_pool also counts callers whose time has run out.
    """

    class CountingPool(base):  # type: ignore[misc]
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.stabilize_callers: deque[None] = deque()
            super().__init__(*args, **kwargs)

        def getconn(self, timeout: float | None = None) -> Any:
            self.stabilize_callers.append(None)
            try:
                return super().getconn(timeout)
            finally:
                self.stabilize_callers.pop()

    return CountingPool


def begin_attempts(pool: Any) -> None:
    """Begin a new series of connection attempts, which psycopg_pool does when a borrow finds no connection.

    A pool that has its minimum of connections needs no other one while nobody waits for it.
    """
    from psycopg import OperationalError

    stats = pool.get_stats()
    if stats["pool_size"] >= stats["pool_min"] and not pool.stabilize_callers:
        return
    with suppress(OperationalError):
        pool.putconn(pool.getconn(timeout=_BORROW_SECONDS))
