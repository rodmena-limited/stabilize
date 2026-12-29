"""A deadline for what this thread sends to PostgreSQL, kept on the client's side of the connection."""

from __future__ import annotations

import selectors
import time
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

_deadline: ContextVar[float | None] = ContextVar("stabilize_statement_deadline", default=None)


def current_deadline() -> float | None:
    return _deadline.get()


@contextmanager
def answers_within(seconds: float) -> Iterator[None]:
    """End each wait of this thread for an engine connection's server *seconds* from now.

    A wait that ends closes its connection and raises ``psycopg.OperationalError``.
    """
    token = _deadline.set(time.monotonic() + seconds)
    try:
        yield
    finally:
        _deadline.reset(token)


def wait_until(conn: Any, gen: Generator[Any, Any, Any], deadline: float) -> Any:
    """Run psycopg's generator *gen* on the socket of *conn* until it returns or *deadline* passes."""
    import psycopg

    try:
        wanted = next(gen)
        with selectors.DefaultSelector() as selector:
            selector.register(conn.pgconn.socket, wanted)
            while True:
                left = deadline - time.monotonic()
                ready = selector.select(left) if left > 0 else []
                if ready:
                    wanted = gen.send(ready[0][1])
                    selector.modify(conn.pgconn.socket, wanted)
                elif time.monotonic() >= deadline:
                    break
    except StopIteration as finished:
        return finished.value
    conn.close()
    raise psycopg.OperationalError("the server did not answer in the time allowed, and the connection was closed")
