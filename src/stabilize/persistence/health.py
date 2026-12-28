"""Whether a store can do its work: the database answers in time, accepts writes and has room for them."""

from __future__ import annotations

import os
import shutil
import sqlite3
from pathlib import Path
from typing import Any

from stabilize.persistence.deadline import answers_within

SPILLED_ROWS = 10_000
ROOM_BYTES = 1_000_000

POSTGRES_CHECK = (
    "SET LOCAL work_mem = '64kB'; SET LOCAL temp_tablespaces = ''; "
    "SELECT pg_is_in_recovery() AS standby, current_setting('transaction_read_only') AS read_only, "
    f"CASE WHEN pg_size_bytes(current_setting('temp_file_limit')) NOT BETWEEN 0 AND {ROOM_BYTES} "
    f"THEN (SELECT count(*) FROM generate_series(1, {SPILLED_ROWS})) END AS spilled"
)


def postgres_is_healthy(pool: Any, seconds: float) -> bool:
    """Whether a connection of *pool* reaches, within *seconds*, a server that accepts writes and has room.

    The check writes a temporary file of about 300 kB in the default tablespace of the database, which
    a server without room refuses. It writes no table and no write-ahead log.
    """
    try:
        from psycopg.rows import tuple_row

        with (
            answers_within(seconds),
            pool.connection(timeout=seconds) as conn,
            conn.cursor(row_factory=tuple_row) as cur,
        ):
            cur.execute(POSTGRES_CHECK)
            while cur.nextset():
                pass
            standby, read_only, _spilled = cur.fetchone()
    except Exception:
        return False
    return not standby and read_only == "off"


def sqlite_is_healthy(conn: sqlite3.Connection, path: str, seconds: float) -> bool:
    """Whether the file at *path* can be read within *seconds* and written, on a disk with room for a megabyte."""
    try:
        if path == ":memory:":
            conn.execute("SELECT 1")
            return True
        busy_ms = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
        conn.execute(f"PRAGMA busy_timeout = {int(seconds * 1000)}")
        try:
            conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        finally:
            conn.execute(f"PRAGMA busy_timeout = {busy_ms}")
        folder = Path(path).resolve().parent
        writable = os.access(path, os.W_OK) and os.access(folder, os.W_OK)
        return writable and shutil.disk_usage(folder).free >= ROOM_BYTES
    except (sqlite3.Error, OSError):
        return False
