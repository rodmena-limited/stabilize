"""is_healthy answers in time, and says no when the store cannot be read or written."""

from __future__ import annotations

import shutil
import threading
import time
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from stabilize import SqliteWorkflowStore
from stabilize.persistence.pool_options import PoolOptions
from tests.stalling_proxy import stalling


def _store(url: str, **options: Any) -> Any:
    from stabilize.persistence.postgres import PostgresWorkflowStore

    return PostgresWorkflowStore(url, options=PoolOptions(**{"min_size": 1, "max_size": 2, **options}))


def _asked(store: Any, timeout: float, patience: float) -> tuple[bool | None, float]:
    """The answer of is_healthy and the seconds it took; None when it takes longer than *patience*."""
    answers: list[bool] = []
    begun = time.monotonic()
    thread = threading.Thread(target=lambda: answers.append(store.is_healthy(timeout=timeout)), daemon=True)
    thread.start()
    thread.join(patience)
    return (answers[0] if answers else None), time.monotonic() - begun


def _check(conn: Any) -> None:
    conn.execute("SELECT 1")
    conn.commit()


@pytest.mark.parametrize("options", [{}, {"check": _check}], ids=["as_it_is", "with_a_check"])
def test_a_server_that_stops_answering_is_unhealthy_in_time(postgres_url: str, options: dict[str, Any]) -> None:
    with stalling(postgres_url) as (proxy, url):
        store = _store(url, **options)
        try:
            assert store.is_healthy(timeout=5.0)
            proxy.stall()
            answer, seconds = _asked(store, 0.5, 4.0)
            assert answer is False, f"is_healthy(timeout=0.5) had no answer after {seconds:.1f} s"
            assert seconds < 1.0
            proxy.resume()
            deadline = time.monotonic() + 15
            while not store.is_healthy(timeout=2.0):
                assert time.monotonic() < deadline, "the store stays unhealthy after the server answers again"
                time.sleep(0.1)
        finally:
            proxy.resume()
            proxy.close()
            store.close()


def test_a_database_that_accepts_no_writes_is_unhealthy(postgres_url: str) -> None:
    reads_only = _store(postgres_url, connect_kwargs={"options": "-c default_transaction_read_only=on"})
    writes = _store(postgres_url)
    try:
        assert not reads_only.is_healthy(timeout=5.0), "a store that cannot write says it is healthy"
        assert writes.is_healthy(timeout=5.0)
    finally:
        reads_only.close()
        writes.close()


def test_the_health_check_leaves_the_session_as_it_was(postgres_url: str) -> None:
    store = _store(postgres_url, max_size=1, connect_kwargs={"options": "-c work_mem=7MB"})
    try:
        assert store.is_healthy(timeout=5.0)
        with store._pool.connection() as conn:
            row = conn.execute(
                "SELECT current_setting('work_mem') AS work_mem, current_setting('temp_tablespaces') AS spaces"
            ).fetchone()
        assert row == {"work_mem": "7MB", "spaces": ""}
    finally:
        store.close()


def test_a_limit_on_temporary_files_does_not_make_the_store_unhealthy(postgres_url: str) -> None:
    store = _store(postgres_url, connect_kwargs={"options": "-c temp_file_limit=100kB"})
    try:
        assert store.is_healthy(timeout=5.0)
    finally:
        store.close()


@pytest.mark.parametrize("fault", ["the file is gone", "the file is damaged", "the disk is full"])
def test_a_sqlite_store_that_cannot_work_is_unhealthy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    path = tmp_path / "flow.db"
    store = SqliteWorkflowStore(f"sqlite:///{path}", create_tables=True)
    try:
        assert store.is_healthy()
        if fault == "the file is gone":
            path.unlink()
        elif fault == "the file is damaged":
            path.write_bytes(b"not a database" * 4096)
        else:

            class Usage(NamedTuple):
                total: int
                used: int
                free: int

            monkeypatch.setattr(shutil, "disk_usage", lambda _path: Usage(10, 10, 0))
        assert not store.is_healthy(), f"{fault}, and the store says it is healthy"
        monkeypatch.undo()
        if fault == "the disk is full":
            assert store.is_healthy()
    finally:
        store.close()


def test_a_locked_sqlite_file_does_not_hold_the_answer_up(tmp_path: Path) -> None:
    import sqlite3

    path = tmp_path / "flow.db"
    store = SqliteWorkflowStore(f"sqlite:///{path}", create_tables=True)
    other = sqlite3.connect(path, isolation_level=None)
    try:
        other.execute("BEGIN EXCLUSIVE")
        begun = time.monotonic()
        answer = store.is_healthy(timeout=0.3)
        seconds = time.monotonic() - begun
        assert (answer, seconds < 1.0) == (False, True), f"answered {answer} after {seconds:.1f} s"
        other.execute("ROLLBACK")
        assert store.is_healthy(timeout=0.3)
    finally:
        other.close()
        store.close()
