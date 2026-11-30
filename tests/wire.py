"""Counting round trips to PostgreSQL from libpq's own protocol trace.

A round trip is one frontend Query message or one frontend Sync message: libpq waits for the server after each.
Statements sent in pipeline mode share one Sync. Needs libpq 14 or later.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any


class Wire:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        self._read = 0
        self._traced: set[int] = set()

    def on_borrow(self, conn: Any) -> None:
        """PoolOptions.on_borrow: start tracing a connection the first time it is borrowed."""
        from psycopg import pq

        if id(conn.pgconn) in self._traced:
            return
        conn.pgconn.trace(self._fd)
        conn.pgconn.set_trace_flags(pq.Trace.SUPPRESS_TIMESTAMPS)
        self._traced.add(id(conn.pgconn))

    def cut(self) -> list[str]:
        """The round trips sent since the last cut, each as its message type and what libpq printed after it."""
        with open(self.path, "rb") as fh:
            fh.seek(self._read)
            data = fh.read()
        complete = data.rfind(b"\n") + 1
        self._read += complete
        trips = []
        for line in data[:complete].decode(errors="replace").splitlines():
            fields = line.split("\t")
            if len(fields) >= 3 and fields[0] == "F" and fields[2] in ("Query", "Sync"):
                trips.append(" ".join(fields[2:]).strip())
        return trips

    def close(self) -> None:
        os.close(self._fd)
