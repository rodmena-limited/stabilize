from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest

from stabilize.models.stage import StageExecution
from stabilize.models.task import TaskExecution
from stabilize.models.workflow import Workflow
from stabilize.persistence.pool_options import PoolOptions
from stabilize.persistence.store import WorkflowNotFoundError
from stabilize.persistence.tenancy import TenantContextError
from tests.mg_support import scratch_database, stabilize

psycopg = pytest.importorskip("psycopg")

SWITCH = "STABILIZE_PG_PIPELINE"
ONE = PoolOptions(min_size=1, max_size=1)


@pytest.fixture(autouse=True)
def framed_at_any_distance(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(SWITCH, "1")


def _store(url: str, tenant: str = "", options: PoolOptions = ONE) -> Any:
    from stabilize.persistence.postgres import PostgresWorkflowStore

    return PostgresWorkflowStore(url, tenant=tenant, options=options)


def _status(conn: Any) -> str:
    return str(conn.info.transaction_status.name)


def _workflow() -> Workflow:
    task = TaskExecution.create(name="t", implementing_class="noop", stage_start=True, stage_end=True)
    return Workflow.create(
        application="framed", name="w", stages=[StageExecution(ref_id="s0", type="noop", name="S0", tasks=[task])]
    )


@pytest.fixture()
def single_db(postgres_container: Any) -> Iterator[str]:
    with scratch_database(postgres_container, "framed") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        yield url


@pytest.fixture()
def tenancy_db(postgres_container: Any) -> Iterator[str]:
    with scratch_database(postgres_container, "framedt") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        assert stabilize("mg-tenancy", "enable", "--db-url", url).returncode == 0
        yield url


def _commit(conn: Any) -> None:
    conn.commit()


def _rollback(conn: Any) -> None:
    conn.rollback()


def _fail_then_rollback(conn: Any) -> None:
    with pytest.raises(psycopg.errors.UndefinedTable):
        conn.execute("SELECT 1 FROM no_such_table")
    assert _status(conn) == "INERROR"
    conn.rollback()


def _leave_open(conn: Any) -> None:
    return None


ENDINGS: dict[str, Callable[[Any], None]] = {
    "commit": _commit,
    "rollback": _rollback,
    "error-then-rollback": _fail_then_rollback,
    "returned-open": _leave_open,
}


@pytest.mark.parametrize("ending", list(ENDINGS))
def test_a_framed_transaction_leaves_its_connection_out_of_autocommit(single_db: str, ending: str) -> None:
    store = _store(single_db)
    try:
        with store._borrow():
            pass
        with store._borrow() as conn:
            assert conn.autocommit is False
            assert conn.execute("SELECT 1 AS one").fetchone()["one"] == 1
            assert _status(conn) == "INTRANS", "the first statement opened no transaction"
            assert conn.autocommit is True, "the transaction start was not framed, so this test shows nothing"
            ENDINGS[ending](conn)
            if ending != "returned-open":
                assert (_status(conn), conn.autocommit) == ("IDLE", False), f"after {ending}"
            first = conn
        with store._borrow() as conn:
            assert conn is first, "the pool of one handed out another connection"
            assert (_status(conn), conn.autocommit) == ("IDLE", False), f"the connection came back after {ending}"
            assert conn.execute("SELECT 2 AS two").fetchone()["two"] == 2
    finally:
        store.close()


def test_a_first_statement_that_fails_leaves_a_failed_transaction_to_roll_back(single_db: str) -> None:
    store = _store(single_db)
    try:
        with store._borrow():
            pass
        with store._borrow() as conn:
            with pytest.raises(psycopg.errors.UndefinedTable) as raised:
                conn.execute("SELECT 1 FROM no_such_table")
            assert raised.value.sqlstate == "42P01"
            assert _status(conn) == "INERROR", "the failed first statement left no transaction to roll back"
            conn.rollback()
            assert (_status(conn), conn.autocommit) == ("IDLE", False)
            assert conn.execute("SELECT 3 AS three").fetchone()["three"] == 3
    finally:
        store.close()


def test_a_first_statement_that_holds_two_statements_runs_both(single_db: str) -> None:
    store = _store(single_db)
    try:
        with store._borrow():
            pass
        with store._borrow() as conn:
            cursor = conn.execute("SELECT 1 AS one; SELECT 2 AS two")
            assert cursor.fetchone()["one"] == 1
            assert cursor.nextset() is True
            assert cursor.fetchone()["two"] == 2
            assert _status(conn) == "INTRANS"
    finally:
        store.close()


def _repeatable_read(conn: Any) -> None:
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ


def _read_only(conn: Any) -> None:
    conn.read_only = True


def _deferrable(conn: Any) -> None:
    conn.deferrable = True


HOST_SETTINGS: dict[str, tuple[Callable[[Any], None], str, str, str]] = {
    "isolation-level": (_repeatable_read, "transaction_isolation", "repeatable read", "read committed"),
    "read-only": (_read_only, "transaction_read_only", "on", "off"),
    "deferrable": (_deferrable, "transaction_deferrable", "on", "off"),
}


@pytest.mark.parametrize("setting", list(HOST_SETTINGS))
def test_a_transaction_setting_the_host_put_on_the_connection_is_kept(single_db: str, setting: str) -> None:
    configure, name, wanted, default = HOST_SETTINGS[setting]
    plain = _store(single_db)
    try:
        with plain._borrow():
            pass
        with plain._borrow() as conn:
            assert conn.execute(f"SHOW {name}").fetchone()[name] == default
            assert conn.autocommit is True, "the control transaction was not framed, so this test shows nothing"
    finally:
        plain.close()
    hosted = _store(single_db, options=PoolOptions(min_size=1, max_size=1, configure=configure))
    try:
        with hosted._borrow():
            pass
        with hosted._borrow() as conn:
            found = conn.execute(f"SHOW {name}").fetchone()[name]
            assert found == wanted, f"the first statement of a transaction ran with {name} = {found}"
    finally:
        hosted.close()


def test_a_read_made_first_in_a_transaction_block_runs_inside_the_transaction(single_db: str) -> None:
    store = _store(single_db, options=PoolOptions(min_size=1, max_size=2))
    try:
        workflow = _workflow()
        store.store(workflow)
        stage_id = workflow.stages[0].id
        with store.transaction() as txn:
            assert _status(txn._conn) == "IDLE", "the block had run a statement already, so this test shows nothing"
            assert store.retrieve_stage(stage_id).id == stage_id
            assert _status(txn._conn) == "INTRANS", "the read ran outside the transaction it was made in"
    finally:
        store.close()


def _raw_commit(conn: Any) -> None:
    conn.execute("SELECT 1")
    conn.execute("COMMIT")


def _transaction_block(conn: Any) -> None:
    with conn.transaction():
        conn.execute("SELECT 1")


ENDED_BEHIND: dict[str, Callable[[Any], None]] = {"raw-commit": _raw_commit, "transaction-block": _transaction_block}


@pytest.mark.parametrize(
    ("how", "switch"),
    [("raw-commit", "1"), ("transaction-block", "1"), ("raw-commit", "0"), ("transaction-block", "0")],
    ids=["raw-commit-framed", "transaction-block-framed", "raw-commit-plain", "transaction-block-plain"],
)
def test_a_statement_after_a_transaction_that_ended_without_commit_runs_armed_in_a_new_one(
    tenancy_db: str, how: str, switch: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(SWITCH, switch)
    store = _store(tenancy_db, tenant="acme")
    try:
        with store._borrow():
            pass
        with store._borrow() as conn:
            ENDED_BEHIND[how](conn)
            assert _status(conn) == "IDLE", f"{how} left a transaction open, so this test shows nothing"
            row = conn.execute("SELECT current_setting('stabilize.tenant', true) AS tenant").fetchone()
            assert row["tenant"] == "acme", f"the statement after {how} ran with tenant {row['tenant']!r}"
            assert _status(conn) == "INTRANS", f"the statement after {how} ran outside a transaction"
    finally:
        store.close()


class Host:
    """A PoolOptions.on_borrow hook that leaves the tenant setting at whatever ``value`` holds."""

    def __init__(self) -> None:
        self.value = ""

    def __call__(self, conn: Any) -> None:
        conn.execute("SELECT set_config('stabilize.tenant', %s, false)", (self.value,))
        conn.commit()


@pytest.fixture()
def hostile(tenancy_db: str) -> Iterator[tuple[Any, Host]]:
    host = Host()
    store = _store(tenancy_db, tenant="acme", options=PoolOptions(min_size=1, max_size=1, on_borrow=host))
    try:
        assert store.count_by_application("framed") == 0
        yield store, host
    finally:
        store.close()


@pytest.mark.parametrize("switch", ["1", "0"], ids=["framed", "plain"])
def test_a_refused_arm_is_refused_again_at_the_next_statement(
    hostile: tuple[Any, Host], switch: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(SWITCH, switch)
    store, host = hostile
    host.value = "intruder"
    with store._borrow() as conn:
        with pytest.raises(TenantContextError, match="intruder"):
            conn.execute("SELECT 1")
        if switch == "1":
            assert (_status(conn), conn.autocommit) == ("IDLE", False), "the refused transaction was left open"
        with pytest.raises(TenantContextError, match="intruder"):
            conn.execute("SELECT current_setting('stabilize.tenant', true) AS tenant")
        conn.rollback()


def test_a_write_sent_with_a_refused_arm_is_not_stored(hostile: tuple[Any, Host], tenancy_db: str) -> None:
    store, host = hostile
    workflow = _workflow()
    host.value = "intruder"
    with pytest.raises(TenantContextError, match="intruder"):
        store.store(workflow)
    host.value = ""
    with pytest.raises(WorkflowNotFoundError):
        store.retrieve(workflow.id)
    store.store(workflow)
    assert store.retrieve(workflow.id).id == workflow.id


def test_a_load_whose_arm_is_refused_returns_no_rows(hostile: tuple[Any, Host]) -> None:
    store, host = hostile
    workflow = _workflow()
    store.store(workflow)
    stage_id = workflow.stages[0].id
    assert store.retrieve_stage(stage_id).id == stage_id
    host.value = "intruder"
    with pytest.raises(TenantContextError, match="intruder"):
        store.retrieve_stage(stage_id)
    with pytest.raises(TenantContextError, match="intruder"):
        store.retrieve(workflow.id)
    host.value = ""
    with store._borrow() as conn:
        assert (_status(conn), conn.autocommit) == ("IDLE", False), "a refused load left the connection changed"
    assert store.retrieve(workflow.id).id == workflow.id


@pytest.mark.parametrize(
    ("switch", "near", "framed"),
    [
        (None, 60.0, False),
        ("auto", 60.0, False),
        (None, 0.0, True),
        ("1", 60.0, True),
        ("0", 0.0, False),
    ],
    ids=["near", "auto-near", "far", "on-near", "off-far"],
)
def test_the_distance_to_the_server_decides_unless_the_switch_is_set(
    single_db: str, monkeypatch: pytest.MonkeyPatch, switch: str | None, near: float, framed: bool
) -> None:
    from stabilize.persistence import framing

    if psycopg.pq.__impl__ != "python":
        pytest.skip("the C implementation is framed at any distance")
    if switch is None:
        monkeypatch.delenv(SWITCH)
    else:
        monkeypatch.setenv(SWITCH, switch)
    monkeypatch.setattr(framing, "NEAR_SECONDS", near)
    store = _store(single_db)
    try:
        with store._borrow() as conn:
            conn.execute("SELECT 1")
            conn.commit()
        with store._borrow() as conn:
            assert conn.autocommit is False, "measuring the distance left the connection in autocommit mode"
            assert conn.execute("SELECT 1 AS one").fetchone()["one"] == 1
            assert _status(conn) == "INTRANS"
            assert conn.autocommit is framed
            conn.commit()
            assert (_status(conn), conn.autocommit) == ("IDLE", False)
    finally:
        store.close()


def test_a_start_that_carries_the_tenant_is_framed_on_a_near_server(
    tenancy_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from stabilize.persistence import framing

    monkeypatch.delenv(SWITCH)
    monkeypatch.setattr(framing, "NEAR_SECONDS", 60.0)
    store = _store(tenancy_db, "acme")
    try:
        for _ in range(2):
            with store._borrow() as conn:
                conn.execute("SELECT 1")
                assert conn.autocommit is True
                conn.commit()
    finally:
        store.close()
