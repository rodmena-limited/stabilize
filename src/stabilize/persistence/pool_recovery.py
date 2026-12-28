"""Connection attempts of a pool while PostgreSQL is away."""

from __future__ import annotations

import math
from contextlib import suppress
from typing import Any

DEFAULT_RECONNECT_TIMEOUT = 10.0

_BORROW_SECONDS = 0.01


def validate_reconnect_timeout(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < math.inf:
        raise ValueError(f"reconnect_timeout must be a positive finite number of seconds, not {value!r}")


def begin_attempts(pool: Any) -> None:
    """Begin a new series of connection attempts, which psycopg_pool does when a borrow finds no connection."""
    from psycopg import OperationalError

    with suppress(OperationalError):
        pool.putconn(pool.getconn(timeout=_BORROW_SECONDS))
