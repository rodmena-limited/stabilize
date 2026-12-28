"""A wrong schema is refused, a refused connection says why, a silent network ends, and a short lock limit holds."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from typing import Any

import pytest

from stabilize import Workflow
from stabilize.persistence.pool_options import PoolOptions
from tests.mg_support import scratch_database, stabilize, with_schema
from tests.stalling_proxy import refusing

OWN_OPTIONS = {"options": "-c statement_timeout=60000"}


def _store(url: str, schema: str | None = None, **options: Any) -> Any:
    from stabilize.persistence.postgres import PostgresWorkflowStore

    return PostgresWorkflowStore(url, schema=schema, options=PoolOptions(min_size=1, max_size=2, **options))


def _queue(url: str, schema: str | None = None, **options: Any) -> Any:
    from stabilize.queue import PostgresQueue

    return PostgresQueue(url, schema=schema, options=PoolOptions(min_size=1, max_size=2, **options))


@pytest.fixture
def two_schemas(postgres_container: Any) -> Iterator[str]:
    """A database with the engine's tables in the schemas public and app_b."""
    with scratch_database(postgres_container, "twoschemas") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        import psycopg

        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute("CREATE SCHEMA app_b")
        assert stabilize("mg-up", "--db-url", with_schema(url, "app_b")).returncode == 0
        yield url


@pytest.mark.parametrize("part", ["store", "queue"])
def test_tables_of_another_schema_are_refused_before_a_write(two_schemas: str, part: str) -> None:
    from stabilize.persistence.tenancy import EngineSchemaError

    workflow = Workflow.create(application="schemas", name="astray", stages=[])
    if part == "store":
        astray = _store(two_schemas, schema="app_b", connect_kwargs=OWN_OPTIONS)
    else:
        astray = _queue(two_schemas, schema="app_b", connect_kwargs=OWN_OPTIONS)
    try:
        refusal = None
        try:
            astray.store(workflow) if part == "store" else astray.size()
        except EngineSchemaError as error:
            refusal = str(error)
        assert refusal, f"the {part} for schema app_b used the tables of schema public"
        for named in ("schema app_b", "leads to public.", "ignore_startup_parameters", "ALTER ROLE"):
            assert named in refusal, refusal
    finally:
        astray.close()


def test_a_schema_that_the_search_path_reaches_is_used(two_schemas: str) -> None:
    import psycopg

    workflow = Workflow.create(application="schemas", name="right", stages=[])
    for options in ({}, {"connect_kwargs": {"options": "-c search_path=app_b -c statement_timeout=60000"}}):
        store = _store(two_schemas, schema="app_b", **options)
        try:
            if not options:
                store.store(workflow)
            assert store.retrieve(workflow.id).name == "right"
        finally:
            store.close()
    with psycopg.connect(two_schemas) as conn:
        in_b = conn.execute("SELECT count(*) FROM app_b.pipeline_executions").fetchone()
        in_public = conn.execute("SELECT count(*) FROM public.pipeline_executions").fetchone()
    assert (in_b, in_public) == ((1,), (0,))


@pytest.mark.parametrize(
    ("answer", "named"),
    [
        ("unsupported startup parameter in options: lock_timeout", "ignore_startup_parameters"),
        ('password authentication failed for user "nobody"', "password authentication failed"),
    ],
    ids=["a_pooler", "a_password"],
)
def test_a_wait_for_a_connection_says_why_there_is_none(answer: str, named: str) -> None:
    from psycopg_pool import PoolTimeout

    with refusing(answer) as port:
        store = _store(f"postgresql://nobody:s3cretword@127.0.0.1:{port}/x", acquire_timeout=1.0)
        try:
            with pytest.raises(PoolTimeout) as refused:
                store.retrieve("none")
        finally:
            store.close()
    text = str(refused.value)
    assert named in text, f"the error does not say why the pool has no connection: {text}"
    assert answer in text
    assert "s3cretword" not in text
    assert ("PgBouncer" in text) == ("startup parameter" in answer)


def _socket_option(conn: Any, name: str) -> int:
    with socket.fromfd(conn.pgconn.socket, socket.AF_INET, socket.SOCK_STREAM) as copy:
        return copy.getsockopt(socket.IPPROTO_TCP, getattr(socket, name))


def test_a_statement_on_a_dead_network_ends_within_ninety_seconds(postgres_url: str) -> None:
    store = _store(postgres_url)
    try:
        with store._pool.connection() as conn:
            unanswered_ms = _socket_option(conn, "TCP_USER_TIMEOUT")
            idle = _socket_option(conn, "TCP_KEEPIDLE")
            probes = _socket_option(conn, "TCP_KEEPINTVL") * _socket_option(conn, "TCP_KEEPCNT")
        assert 0 < unanswered_ms <= 90_000, f"unanswered data is given up after {unanswered_ms} ms (0 is never)"
        assert idle + probes <= 90, f"a silent server is given up after {idle + probes} s"
    finally:
        store.close()


def test_network_settings_of_the_caller_are_kept(postgres_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from stabilize.persistence.network_options import network_options

    joined = "&" if "?" in postgres_url else "?"
    store = _store(f"{postgres_url}{joined}keepalives_idle=77", connect_kwargs={"tcp_user_timeout": 12_345})
    try:
        with store._pool.connection() as conn:
            assert (_socket_option(conn, "TCP_KEEPIDLE"), _socket_option(conn, "TCP_USER_TIMEOUT")) == (77, 12_345)
    finally:
        store.close()
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "3")
    assert "connect_timeout" not in network_options({}, "postgresql://h/d")
    monkeypatch.delenv("PGCONNECT_TIMEOUT")
    assert network_options({}, "postgresql://h/d")["connect_timeout"] == 10


def test_the_admission_lock_keeps_a_shorter_lock_timeout(postgres_url: str) -> None:
    import psycopg

    holder, waiter = _store(postgres_url), _store(postgres_url, lock_timeout=0.4)
    outcome: list[str] = []

    def wait_for_it() -> None:
        try:
            with waiter.transaction() as txn:
                txn.lock_admission("one-at-a-time")
            outcome.append("taken")
        except psycopg.errors.LockNotAvailable:
            outcome.append("refused")

    try:
        with holder.transaction() as txn:
            txn.lock_admission("one-at-a-time")
            begun = time.monotonic()
            thread = threading.Thread(target=wait_for_it)
            thread.start()
            thread.join(4.0)
            seconds = time.monotonic() - begun
        thread.join(30.0)
        assert outcome == ["refused"], f"with lock_timeout=0.4 the wait went on for {seconds:.1f} s: {outcome}"
        wait_for_it()
        assert outcome == ["refused", "taken"]
    finally:
        holder.close()
        waiter.close()


@pytest.mark.parametrize(("configured", "effective"), [(None, "30s"), (120.0, "30s"), (2.5, "2500ms")])
def test_the_admission_lock_waits_thirty_seconds_at_most(
    postgres_url: str, configured: float | None, effective: str
) -> None:
    store = _store(postgres_url, lock_timeout=configured)
    try:
        with store.transaction() as txn:
            txn.lock_admission("limit")
            row = txn._conn.execute("SELECT current_setting('lock_timeout') AS held").fetchone()
        assert row["held"] == effective
    finally:
        store.close()
