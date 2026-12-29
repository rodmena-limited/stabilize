"""A psycopg_pool ConnectionPool that runs a caller hook on every borrow."""

from __future__ import annotations

import functools
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from stabilize.persistence.connect_errors import CONNECT_ARGUMENT
from stabilize.persistence.deadline import current_deadline, wait_until

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


class BorrowHookError(RuntimeError):
    """PoolOptions.on_borrow left the borrowed connection inside a transaction."""


@functools.cache
def borrow_hook_pool_class() -> type[Any]:
    """The ConnectionPool subclass used when PoolOptions.on_borrow is set."""
    from psycopg.pq import TransactionStatus
    from psycopg_pool import ConnectionPool

    class BorrowHookPool(ConnectionPool[Any]):
        def __init__(self, *args: Any, on_borrow: Callable[[Any], None], **kwargs: Any) -> None:
            self._stabilize_on_borrow = on_borrow
            super().__init__(*args, **kwargs)

        @contextmanager
        def connection(self, timeout: float | None = None) -> Iterator[Any]:
            with super().connection(timeout) as conn:
                self._stabilize_on_borrow(conn)
                if conn.info.transaction_status != TransactionStatus.IDLE:
                    raise BorrowHookError(
                        "PoolOptions.on_borrow left the connection inside a transaction; "
                        "set session-level state and commit before returning"
                    )
                yield conn

    return BorrowHookPool


def engine_connection_class() -> type[Any]:
    """Psycopg's Connection with a tenant arm that runs before the next statement, and a deadline for answers.

    ``armed()`` marks the connection pending; the cursor's ``execute`` arms it before the first
    statement, and ``commit``/``rollback`` mark it pending again so the next statement re-arms.
    A commit that ends a borrow therefore costs nothing. A statement that finds no transaction open
    on an armed connection, because the last one ended without ``commit()`` or ``rollback()``, is
    treated as the first statement of a new one. Where ``framing.can_frame`` and ``framing.start_pays``
    allow, the first statement of a transaction is sent together with BEGIN and the arm (``framing``).

    ``deadline.answers_within`` ends the waits of its thread for the server's answers.
    """
    import psycopg

    from stabilize.persistence import framing

    class EngineCursor(psycopg.Cursor):
        def execute(self, query: Any, params: Any = None, **kwargs: Any) -> Any:
            connection: Any = self.connection
            if connection._stabilize_arm is not None and not connection._stabilize_arming:
                if not connection._stabilize_pending and framing.between_transactions(connection):
                    connection._stabilize_left_transaction()
                if connection._stabilize_pending:
                    if (
                        framing.one_statement(query, params)
                        and framing.can_frame(connection)
                        and framing.start_pays(connection)
                    ):
                        with framing.transaction_start(connection):
                            return super().execute(query, params, **kwargs)
                    connection._stabilize_arm_if_pending()
            return super().execute(query, params, **kwargs)

        def executemany(self, query: Any, params_seq: Any, **kwargs: Any) -> Any:
            connection: Any = self.connection
            if connection._stabilize_arm is not None and not connection._stabilize_arming:
                if not connection._stabilize_pending and framing.between_transactions(connection):
                    connection._stabilize_left_transaction()
                connection._stabilize_arm_if_pending()
            return super().executemany(query, params_seq, **kwargs)

    class EngineConnection(psycopg.Connection):
        _stabilize_arm: Callable[[], Any] | None = None
        _stabilize_parts: tuple[Any, Any, Any] | None = None
        _stabilize_pending: bool = False
        _stabilize_arming: bool = False
        _stabilize_framed: bool = False
        _stabilize_frames: bool = True
        _stabilize_near: bool = False
        _stabilize_begin: Any = None

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.cursor_factory = EngineCursor

        @classmethod
        def connect(cls, conninfo: str = "", **kwargs: Any) -> Any:
            errors = kwargs.pop(CONNECT_ARGUMENT, None)
            if errors is None:
                return super().connect(conninfo, **kwargs)
            with errors.watching():
                connection: Any = super().connect(conninfo, **kwargs)
                try:
                    framing.measure_distance(connection)
                except BaseException:
                    connection.close()
                    raise
                return connection

        def wait(self, gen: Any, *args: Any, **kwargs: Any) -> Any:
            deadline = current_deadline()
            return super().wait(gen, *args, **kwargs) if deadline is None else wait_until(self, gen, deadline)

        def commit(self) -> None:
            try:
                super().commit()
            finally:
                if self._stabilize_framed:
                    framing.unframe(self)
            if self._stabilize_arm is not None:
                self._stabilize_pending = True

        def rollback(self) -> None:
            try:
                super().rollback()
            finally:
                if self._stabilize_framed:
                    framing.unframe(self)
            if self._stabilize_arm is not None:
                self._stabilize_pending = True

        def _stabilize_left_transaction(self) -> None:
            if self._stabilize_framed:
                framing.unframe(self)
            self._stabilize_pending = True

        def _stabilize_arm_if_pending(self) -> None:
            arm = self._stabilize_arm
            if arm is None or not self._stabilize_pending:
                return
            self._stabilize_pending = False
            self._stabilize_arming = True
            try:
                arm()
            except BaseException:
                self._stabilize_pending = True
                raise
            finally:
                self._stabilize_arming = False

    return EngineConnection
