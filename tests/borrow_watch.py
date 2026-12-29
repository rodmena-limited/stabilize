"""Every borrow from a psycopg pool, recorded by thread.

NESTED holds each borrow made by a thread that already held a connection of the same pool.
STARVED holds each borrow that timed out, with the sites that held the pool's connections then.
"""

from __future__ import annotations

import os
import re
import sys
import threading
import traceback
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parent.parent
RECORD_DIR_ENV = "BORROW_WATCH_DIR"
POOL_MAX_ENV = "STABILIZE_TEST_POOL_MAX"
POOL_WAIT_ENV = "STABILIZE_TEST_POOL_WAIT"
ENFORCED_FROM = (0, 40, 0)
FRAMES = 7

_lock = threading.Lock()
_held: dict[int, dict[int, list[str]]] = {}
NESTED: list[tuple[str, str]] = []
STARVED: list[tuple[str, str]] = []


def _site() -> str:
    own = str(ROOT)
    frames = [
        f"{Path(frame.filename).relative_to(ROOT)}:{frame.lineno}:{frame.name}"
        for frame in traceback.extract_stack()[:-2]
        if frame.filename.startswith(own) and "/.venv" not in frame.filename and frame.filename != __file__
    ]
    return " > ".join(frames[-FRAMES:]) or "outside the repository"


def install() -> None:
    try:
        from psycopg_pool import ConnectionPool, PoolTimeout
    except ImportError:
        return
    if getattr(ConnectionPool, "_stabilize_borrow_watch", False):
        return
    original = ConnectionPool.connection

    @contextmanager
    def connection(self: Any, timeout: float | None = None) -> Iterator[Any]:
        me = threading.get_ident()
        site = _site()
        with _lock:
            mine = _held.setdefault(id(self), {}).get(me)
            if mine:
                NESTED.append((mine[-1], site))
        borrowed = original(self, timeout)
        try:
            conn = borrowed.__enter__()
        except PoolTimeout:
            with _lock:
                holders = [sites[-1] for sites in _held.get(id(self), {}).values() if sites]
                STARVED.append((" | ".join(holders) or "no holder on record", site))
            raise
        with _lock:
            _held.setdefault(id(self), {}).setdefault(me, []).append(site)
        try:
            yield conn
        except BaseException as error:
            if not borrowed.__exit__(type(error), error, error.__traceback__):
                raise
        else:
            borrowed.__exit__(None, None, None)
        finally:
            with _lock:
                sites = _held.get(id(self), {}).get(me)
                if sites:
                    sites.pop()
                    if not sites:
                        del _held[id(self)][me]

    ConnectionPool.connection = connection  # type: ignore[method-assign]
    ConnectionPool._stabilize_borrow_watch = True  # type: ignore[attr-defined]
    if os.environ.get(POOL_MAX_ENV):
        _shrink_pools(int(os.environ[POOL_MAX_ENV]), float(os.environ.get(POOL_WAIT_ENV, "10")))


def _shrink_pools(size: int, wait: float) -> None:
    from stabilize.persistence.connection import ConnectionManager
    from stabilize.persistence.pool_options import PoolOptions

    original = ConnectionManager.get_postgres_pool

    def get_postgres_pool(
        self: Any, connection_string: str, min_size: Any = None, max_size: Any = None, options: Any = None
    ) -> Any:
        base = options if options is not None else PoolOptions()
        shrunk = replace(base, min_size=min(base.min_size, size), max_size=size, acquire_timeout=wait)
        return original(self, connection_string, options=shrunk)

    ConnectionManager.get_postgres_pool = get_postgres_pool  # type: ignore[method-assign]


def _enforced() -> bool:
    import stabilize

    version = tuple(int(part) for part in re.findall(r"\d+", stabilize.__version__)[:3])
    return version >= ENFORCED_FROM and not os.environ.get(RECORD_DIR_ENV)


def _record(test: str, nested: list[tuple[str, str]], starved: list[tuple[str, str]]) -> None:
    directory = os.environ.get(RECORD_DIR_ENV)
    if not directory or not (nested or starved):
        return
    path = Path(directory) / f"{os.environ.get('PYTEST_XDIST_WORKER', 'main')}.tsv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as out:
        for kind, pairs in (("nested", nested), ("starved", starved)):
            for holder, borrower in pairs:
                out.write(f"{kind}\t{test}\t{holder}\t{borrower}\n")


@pytest.fixture(autouse=True)
def one_connection_per_thread(request: pytest.FixtureRequest) -> Iterator[None]:
    with _lock:
        NESTED.clear()
        STARVED.clear()
    yield
    with _lock:
        nested, starved = list(NESTED), list(STARVED)
        NESTED.clear()
        STARVED.clear()
    _record(request.node.nodeid, nested, starved)
    if not nested or not _enforced() or request.node.get_closest_marker("second_connection"):
        return
    pairs = Counter(nested)
    listed = "; ".join(
        f"[{count}x] held at {holder} AND borrowed at {borrower}" for (holder, borrower), count in pairs.most_common(4)
    )
    pytest.fail(
        f"{len(nested)} borrow(s) by a thread that already held a connection of the same pool: {listed}",
        pytrace=False,
    )


def summarise(directory: str) -> int:
    rows = [
        line.rstrip("\n").split("\t")
        for path in sorted(Path(directory).glob("*.tsv"))
        for line in path.read_text().splitlines()
        if line.strip()
    ]
    for kind in ("nested", "starved"):
        found = [row for row in rows if row[0] == kind]
        pairs = Counter((row[2], row[3]) for row in found)
        tests = {pair: sorted({row[1] for row in found if (row[2], row[3]) == pair}) for pair in pairs}
        named = len({row[1] for row in found})
        print(f"=== {kind}: {len(found)} borrow(s), {len(pairs)} distinct pair(s) of sites, {named} test(s)")
        for (holder, borrower), count in pairs.most_common():
            print(f"[{count}x in {len(tests[(holder, borrower)])} test(s), e.g. {tests[(holder, borrower)][0]}]")
            print(f"    held at     {holder}")
            print(f"    borrowed at {borrower}")
    return len(rows)


if __name__ == "__main__":
    print(f"{summarise(sys.argv[1])} row(s) read from {sys.argv[1]}")
