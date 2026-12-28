"""Sending a transaction's BEGIN, its tenant arm and its first statement to PostgreSQL in one round trip.

A framed transaction start puts the connection in psycopg's autocommit mode, so psycopg sends no BEGIN
of its own, and sends ``BEGIN``, the arm statement when one is due and the caller's statement in one
pipeline. The transaction is an explicit one: it ends at ``commit()`` or ``rollback()``, which take the
connection out of autocommit mode again. ``read_together`` sends the arm and several SELECTs in one
pipeline without a BEGIN; PostgreSQL runs the statements before one Sync as one implicit transaction.

Framing a transaction start saves a round trip and costs CPU time in the Python implementation of
psycopg. ``measure_distance`` therefore times a round trip on each new connection of that implementation.
On a connection whose round trip takes less than ``NEAR_SECONDS``, a transaction start without an arm is
not framed. A start with an arm saves two round trips and is framed at any distance, and so is
``read_together``.

STABILIZE_PG_PIPELINE set to 0, false, no or off switches both off, and any other value except ``auto``
frames at any distance. Unset and ``auto`` decide by the measured round trip.
"""

from __future__ import annotations

import functools
import logging
import os
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from stabilize.persistence.tenancy import arm_refusal, arm_statement, arm_verdict

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

try:
    import psycopg
    from psycopg.pq import TransactionStatus
except ImportError:
    psycopg = None  # type: ignore[assignment]
_PIPELINE_OFF: Any
try:
    from psycopg.pq import PipelineStatus

    _PIPELINE_OFF = PipelineStatus.OFF
except ImportError:
    _PIPELINE_OFF = None

logger = logging.getLogger(__name__)

PIPELINE_ENV = "STABILIZE_PG_PIPELINE"
OFF_VALUES = frozenset({"0", "false", "no", "off"})
AUTO = "auto"
NEAR_SECONDS = 0.0003
FAR_SECONDS = 0.003
MEASUREMENTS = 5
BEGIN = b"BEGIN"

_RAW_EXECUTE: Any = psycopg.Cursor.execute if psycopg is not None else None


@functools.cache
def pipeline_supported() -> bool:
    """Whether this psycopg and the libpq it loaded have pipeline mode."""
    pipeline = getattr(psycopg, "Pipeline", None)
    return pipeline is not None and _PIPELINE_OFF is not None and bool(pipeline.is_supported())


def _pipeline_off(pgconn: Any) -> bool:
    return _PIPELINE_OFF is None or bool(pgconn.pipeline_status == _PIPELINE_OFF)


def _setting() -> str:
    return os.environ.get(PIPELINE_ENV, AUTO).strip().lower() or AUTO


def pipeline_enabled() -> bool:
    return _setting() not in OFF_VALUES


def measure_distance(conn: Any) -> None:
    """Record on *conn*, a new connection, whether its server answers within ``NEAR_SECONDS``.

    Sends ``SELECT 1`` until an answer arrives within that time, one takes longer than ``FAR_SECONDS``,
    or ``MEASUREMENTS`` answers have arrived. Does nothing with psycopg's C implementation or with a
    setting that decides without the distance.
    """
    if psycopg is None or psycopg.pq.__impl__ != "python" or _setting() != AUTO or not pipeline_supported():
        return
    autocommit = conn.autocommit
    conn.autocommit = True
    try:
        with psycopg.Cursor(conn) as cursor:
            for _ in range(MEASUREMENTS):
                begun = time.perf_counter()
                _RAW_EXECUTE(cursor, b"SELECT 1", prepare=False)
                taken = time.perf_counter() - begun
                conn._stabilize_near = taken < NEAR_SECONDS
                if conn._stabilize_near or taken > FAR_SECONDS:
                    return
    finally:
        if not conn.closed:
            conn.autocommit = autocommit


def start_pays(conn: Any) -> bool:
    """Whether framing the next transaction start on *conn* saves more than it costs."""
    if _setting() != AUTO or not getattr(conn, "_stabilize_near", False):
        return True
    return arm_statement(*conn._stabilize_parts) is not None


def can_frame(conn: Any) -> bool:
    """Whether the next statement on *conn* can be sent in a pipeline with its transaction start."""
    if getattr(conn, "_stabilize_parts", None) is None or not getattr(conn, "_stabilize_frames", False):
        return False
    if not (pipeline_enabled() and pipeline_supported()):
        return False
    pgconn = conn.pgconn
    return bool(
        pgconn.transaction_status == TransactionStatus.IDLE
        and _pipeline_off(pgconn)
        and not conn.autocommit
        and conn.isolation_level is None
        and conn.read_only is None
        and conn.deferrable is None
    )


def one_statement(query: Any, params: Any) -> bool:
    """Whether *query* is known to hold one statement.

    Without parameters psycopg uses the simple protocol outside pipeline mode, where one string may
    hold several statements. Pipeline mode cannot send such a string, so a query without parameters
    that contains a semicolon, or is not a string, starts its transaction unframed.
    """
    if params is not None:
        return True
    if isinstance(query, str):
        return ";" not in query
    if isinstance(query, bytes):
        return b";" not in query
    return False


def _begin_cursor(conn: Any) -> Any:
    cursor = conn._stabilize_begin
    if cursor is None or cursor.closed:
        cursor = conn._stabilize_begin = psycopg.Cursor(conn)
    return cursor


def _roll_back(conn: Any) -> None:
    try:
        conn.rollback()
    except Exception as failed:
        logger.warning("rolling back a transaction whose tenant arm was refused failed: %s", failed)


def _arm_outcome(conn: Any, arm_cursor: Any, parts: tuple[Any, Any, Any], exc: BaseException | None) -> None:
    """Raise the engine's refusal when the arm statement failed or its row refuses, after a rollback."""
    if arm_cursor is None:
        return
    try:
        if arm_cursor.pgresult is None:
            refusal = arm_refusal(conn, exc) if exc is not None else None
            if refusal is None:
                return
            raise refusal from exc
        arm_verdict(arm_cursor.fetchone(), *parts)
    except BaseException:
        _roll_back(conn)
        raise
    finally:
        arm_cursor.close()


@contextmanager
def transaction_start(conn: Any) -> Iterator[None]:
    """Send BEGIN, the arm when due and the statement executed inside the block together.

    The caller has checked ``can_frame`` and ``start_pays``. The statement's results are on its cursor
    when the block ends.
    An arm that fails or refuses raises the engine's error after the transaction is rolled back, whatever
    the statement did.
    """
    parts = conn._stabilize_parts
    arm = arm_statement(*parts)
    conn._stabilize_pending = False
    conn.autocommit = True
    arm_cursor = None
    try:
        try:
            with conn.pipeline():
                _RAW_EXECUTE(_begin_cursor(conn), BEGIN, prepare=False)
                if arm is not None:
                    arm_cursor = conn.cursor()
                    psycopg.Cursor.execute(arm_cursor, *arm)
                yield
        finally:
            conn._stabilize_framed = True
    except Exception as exc:
        _arm_outcome(conn, arm_cursor, parts, exc)
        raise
    _arm_outcome(conn, arm_cursor, parts, None)


def unframe(conn: Any) -> None:
    """Take *conn* out of autocommit mode once its framed transaction has ended."""
    if conn.closed:
        conn._stabilize_framed = False
        return
    if conn.pgconn.transaction_status == TransactionStatus.IDLE:
        conn.autocommit = False
        conn._stabilize_framed = False


def between_transactions(conn: Any) -> bool:
    """Whether *conn* has no transaction open and is not in pipeline mode."""
    pgconn = conn.pgconn
    return bool(pgconn.transaction_status == TransactionStatus.IDLE and _pipeline_off(pgconn))


def read_together(conn: Any, statements: Sequence[tuple[Any, Any]]) -> list[Any] | None:
    """Run *statements* as one implicit transaction in one round trip and return a cursor for each.

    None when *conn* cannot: a transaction is open on it, the read joined a connection its thread holds
    (``held.joined``), pipeline mode is off or missing, or the host set autocommit, an isolation level,
    read_only or deferrable on the connection. The tenant arm is sent first when one is due, and its row
    is checked before the cursors are returned.
    """
    if getattr(conn, "_stabilize_joined", 0) or not getattr(conn, "_stabilize_pending", False) or not can_frame(conn):
        return None
    parts = conn._stabilize_parts
    arm = arm_statement(*parts)
    conn._stabilize_pending = False
    conn.autocommit = True
    arm_cursor = None
    cursors: list[Any] = []
    try:
        try:
            with conn.pipeline():
                if arm is not None:
                    arm_cursor = conn.cursor()
                    psycopg.Cursor.execute(arm_cursor, *arm)
                for query, params in statements:
                    cursor = conn.cursor()
                    cursors.append(cursor)
                    psycopg.Cursor.execute(cursor, query, params)
        except Exception as exc:
            _arm_outcome(conn, arm_cursor, parts, exc)
            raise
        _arm_outcome(conn, arm_cursor, parts, None)
    except BaseException:
        for cursor in cursors:
            cursor.close()
        raise
    finally:
        if not conn.closed and conn.pgconn.transaction_status == TransactionStatus.IDLE:
            conn.autocommit = False
        conn._stabilize_pending = conn._stabilize_arm is not None
    return cursors
