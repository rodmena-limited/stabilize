"""Round trips and seconds per stage with PostgreSQL behind a network delay (#117, FaultLine #48).

A chain of no-op stages runs on the synchronous path, single-tenant, through a TCP proxy on 127.0.0.1 that
holds every chunk for DELAY_MS in each direction. Round trips are counted from libpq's protocol trace
(tests/wire.py). The cost of one more stage is the difference between a chain of 6 and a chain of 2,
divided by 4.

  A        one more stage costs at most BUDGET round trips
  B        through the proxy, one more stage takes at most what it took without the proxy, plus BUDGET
           round trip times, plus ALLOWANCE_S
  CONTROL  with STABILIZE_PG_PIPELINE=0 one more stage costs at least ONE_BY_ONE round trips, the
           count of 0.39.0, so the counter is shown to count high
  D        the proxy delays: the traced round trips took at least 0.9 of their number times the
           round trip time
  E        printed, not judged: the same chain with event sourcing on
  F        printed, not judged: the round trips the process sent between a transaction's UPDATE of a
           pipeline_executions row and the end of that transaction, without and with event sourcing,
           for the chain and for workflows of 2, 2 and 6 stages that all start first and all end last,
           with the statements of the longest such transaction (#147, FaultLine's report of a 1.4 s
           wait on such a row)

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/probe_round_trips_per_stage.py
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from _backends import fresh_database  # noqa: E402

from stabilize import (  # noqa: E402
    Orchestrator,
    QueueProcessor,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from tests.wire import Wire  # noqa: E402

BUDGET = 52
ONE_BY_ONE = 90
DELAY_MS = float(os.environ.get("PROBE_DELAY_MS", "5"))
ROUND_TRIP_S = 2 * DELAY_MS / 1000
ALLOWANCE_S = 0.25
SWITCH = "STABILIZE_PG_PIPELINE"


class Noop(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


class DelayProxy:
    def __init__(self, host: str, port: int, delay: float) -> None:
        self._target = (host, port)
        self._delay = delay
        self._loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self.port = 0

    def start(self) -> int:
        self._thread.start()
        if not self._ready.wait(10):
            raise RuntimeError("the delay proxy did not start")
        return self.port

    def stop(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5)

    def _serve(self) -> None:
        asyncio.set_event_loop(self._loop)
        server = self._loop.run_until_complete(asyncio.start_server(self._handle, "127.0.0.1", 0))
        self.port = server.sockets[0].getsockname()[1]
        self._ready.set()
        self._loop.run_forever()
        server.close()

    async def _handle(self, client_reader: Any, client_writer: Any) -> None:
        server_reader, server_writer = await asyncio.open_connection(*self._target)
        await asyncio.gather(
            self._pump(client_reader, server_writer),
            self._pump(server_reader, client_writer),
            return_exceptions=True,
        )

    async def _pump(self, reader: Any, writer: Any) -> None:
        pending: asyncio.Queue[tuple[float, bytes | None]] = asyncio.Queue()

        async def deliver() -> None:
            while True:
                due, data = await pending.get()
                if data is None:
                    writer.close()
                    return
                wait = due - time.monotonic()
                if wait > 0:
                    await asyncio.sleep(wait)
                writer.write(data)
                await writer.drain()

        delivery = asyncio.create_task(deliver())
        try:
            while data := await reader.read(65536):
                pending.put_nowait((time.monotonic() + self._delay, data))
        finally:
            pending.put_nowait((0.0, None))
            await delivery


class RowHeld:
    """Counts the round trips sent while a transaction holds a pipeline_executions row it updated."""

    def __init__(self, wire: Wire) -> None:
        self.wire = wire
        self.holder: Any = None
        self.early = 0
        self.what = ""
        self.statements: list[str] = []
        self.held: list[tuple[str, int, list[str]]] = []
        self.unseen = 0
        self._originals: tuple[Any, Any, Any] | None = None

    def install(self) -> None:
        import psycopg
        from psycopg.pq import PipelineStatus, TransactionStatus

        watch = self
        original_execute = psycopg.Cursor.execute
        original_commit = psycopg.Connection.commit
        original_rollback = psycopg.Connection.rollback
        self._originals = (original_execute, original_commit, original_rollback)

        def execute(cursor: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
            holder = watch.holder
            if holder is not None:
                pgconn = holder.pgconn
                idle = pgconn.transaction_status == TransactionStatus.IDLE
                if idle and pgconn.pipeline_status == PipelineStatus.OFF:
                    watch.unseen += 1
                    watch.holder = None
            result = original_execute(cursor, query, params, **kwargs)
            if watch.holder is not None:
                watch.statements.append(" ".join(str(query).split())[:36])
            if watch.holder is None and isinstance(query, str) and "UPDATE pipeline_executions" in query:
                watch.wire.cut()
                watch.holder = cursor.connection
                watch.early = int(cursor.connection.pgconn.pipeline_status != PipelineStatus.OFF)
                watch.what = "config_version" if "config_version =" in query else "status"
                watch.statements = []
            return result

        def ended(original: Any) -> Any:
            def end(conn: Any) -> None:
                original(conn)
                if conn is watch.holder:
                    watch.held.append((watch.what, len(watch.wire.cut()) - watch.early, watch.statements))
                    watch.holder = None

            return end

        cursor_class: Any = psycopg.Cursor
        connection_class: Any = psycopg.Connection
        cursor_class.execute = execute
        connection_class.commit = ended(original_commit)
        connection_class.rollback = ended(original_rollback)

    def remove(self) -> None:
        import psycopg

        if self._originals is not None:
            cursor_class: Any = psycopg.Cursor
            connection_class: Any = psycopg.Connection
            cursor_class.execute, connection_class.commit, connection_class.rollback = self._originals
            self._originals = None
        self.wire.close()

    def report(self) -> str:
        if not self.held:
            return f"no transaction that updated a workflow row was seen to end ({self.unseen} ended unseen)"
        status = sorted(count for what, count, _ in self.held if what == "status")
        other = sorted(count for what, count, _ in self.held if what != "status")
        longest = max(self.held, key=lambda entry: entry[1])
        return (
            f"after a status update {status} round trips, after a config_version update {other}, "
            f"{self.unseen} ended unseen; the longest ran after its update: {' | '.join(longest[2])}"
        )


def _through(dsn: str, port: int) -> str:
    parts = urlsplit(dsn)
    user = parts.username or ""
    secret = f":{parts.password}" if parts.password else ""
    return urlunsplit((parts.scheme, f"{user}{secret}@127.0.0.1:{port}", parts.path, parts.query, parts.fragment))


def _chain(length: int) -> Workflow:
    return Workflow.create(
        application="round-trips",
        name="chain",
        stages=[
            StageExecution(
                ref_id=f"s{index}",
                type="noop",
                name=f"s{index}",
                requisite_stage_ref_ids=set() if index == 0 else {f"s{index - 1}"},
                tasks=[TaskExecution.create("t", "noop", stage_start=True, stage_end=True)],
            )
            for index in range(length)
        ],
    )


def _fan(length: int) -> Workflow:
    return Workflow.create(
        application="round-trips",
        name="fan",
        stages=[
            StageExecution(
                ref_id=f"s{index}",
                type="noop",
                name=f"s{index}",
                tasks=[TaskExecution.create("t", "noop", stage_start=True, stage_end=True)],
            )
            for index in range(length)
        ],
    )


def measure(
    dsn: str, directory: str, name: str, events: bool = False, held: bool = False, build: Any = _chain
) -> dict[str, Any]:
    from stabilize.persistence.pool_options import PoolOptions
    from stabilize.persistence.postgres import PostgresWorkflowStore
    from stabilize.queue import PostgresQueue

    wire = Wire(f"{directory}/{name}.log")
    options = PoolOptions(on_borrow=wire.on_borrow)
    store = PostgresWorkflowStore(dsn, options=options)
    queue = PostgresQueue(dsn, options=options)
    registry = TaskRegistry()
    registry.register("noop", Noop)
    processor = QueueProcessor(queue, store=store, task_registry=registry)
    event_store: Any = None
    if events:
        from stabilize.events import PostgresEventStore, configure_event_sourcing

        event_store = PostgresEventStore(dsn, options=options)
        configure_event_sourcing(event_store)

    def run(length: int) -> tuple[int, float]:
        workflow = build(length)
        store.store(workflow)
        Orchestrator(queue, store=store).start(workflow)
        wire.cut()
        started = time.monotonic()
        processor.process_all(timeout=300.0)
        seconds = time.monotonic() - started
        trips = len(wire.cut())
        status = store.retrieve(workflow.id).status.name
        if status != "SUCCEEDED":
            raise RuntimeError(f"a workflow of {length} stages ended {status}")
        return trips, seconds

    watch = RowHeld(Wire(wire.path)) if held else None
    try:
        if watch is not None:
            watch.install()
        run(2)
        short_trips, short_seconds = run(2)
        long_trips, long_seconds = run(6)
    finally:
        if watch is not None:
            watch.remove()
        if events:
            from stabilize.events import reset_event_bus, reset_event_recorder

            reset_event_recorder()
            reset_event_bus()
            event_store.close()
        queue.close()
        store.close()
        wire.close()
    return {
        "per_stage": (long_trips - short_trips) / 4,
        "seconds_per_stage": (long_seconds - short_seconds) / 4,
        "trips": float(long_trips),
        "seconds": long_seconds,
        "held": watch.report() if watch is not None else "",
    }


def _held(dsn: str, directory: str, name: str, events: bool, build: Any = _chain) -> str:
    try:
        return str(measure(dsn, directory, name, events=events, held=True, build=build)["held"])
    except Exception as error:
        return f"not measured: {error!r}"


def main() -> int:
    os.environ["STABILIZE_CIRCUIT_BREAKER_ENABLED"] = "false"
    results: list[tuple[str, bool, str]] = []
    with fresh_database("trips") as dsn, tempfile.TemporaryDirectory() as directory:
        migrated = subprocess.run(
            [sys.executable, "-m", "stabilize.cli.main", "mg-up", "--db-url", dsn], capture_output=True, text=True
        )
        if migrated.returncode != 0:
            raise SystemExit(f"stabilize mg-up failed: {migrated.stdout}\n{migrated.stderr}")
        parts = urlsplit(dsn)
        proxy = DelayProxy(parts.hostname or "127.0.0.1", parts.port or 5432, DELAY_MS / 1000)
        delayed = _through(dsn, proxy.start())
        try:
            os.environ[SWITCH] = "1"
            direct = measure(dsn, directory, "direct")
            remote = measure(delayed, directory, "remote")
            os.environ[SWITCH] = "0"
            try:
                plain = measure(dsn, directory, "plain")
            finally:
                os.environ[SWITCH] = "1"
            with_events = measure(dsn, directory, "events", events=True)
            held_plain = _held(dsn, directory, "held", False)
            held_events = _held(dsn, directory, "held-events", True)
            fan_plain = _held(dsn, directory, "fan", False, _fan)
            fan_events = _held(dsn, directory, "fan-events", True, _fan)
        finally:
            proxy.stop()
    limit = direct["seconds_per_stage"] + BUDGET * ROUND_TRIP_S + ALLOWANCE_S
    floor = 0.9 * remote["trips"] * ROUND_TRIP_S
    results.append(
        (
            "A one more stage costs at most the budget of round trips",
            direct["per_stage"] <= BUDGET and remote["per_stage"] <= BUDGET,
            f"{direct['per_stage']:.1f} direct and {remote['per_stage']:.1f} through the proxy, budget {BUDGET}",
        )
    )
    results.append(
        (
            "B one more stage through the proxy stays within the budget of round trip times",
            remote["seconds_per_stage"] <= limit,
            f"{remote['seconds_per_stage']:.2f} s a stage at {ROUND_TRIP_S * 1000:.0f} ms a round trip, "
            f"limit {limit:.2f} s; direct {direct['seconds_per_stage'] * 1000:.0f} ms a stage",
        )
    )
    results.append(
        (
            "CONTROL with the switch off one more stage costs the round trips of 0.39.0",
            plain["per_stage"] >= ONE_BY_ONE,
            f"{plain['per_stage']:.1f} with {SWITCH}=0, at least {ONE_BY_ONE} expected",
        )
    )
    results.append(
        (
            "D the proxy delays every round trip",
            remote["seconds"] >= floor,
            f"{remote['trips']:.0f} round trips of a chain of 6 took {remote['seconds']:.2f} s, "
            f"at least {floor:.2f} s expected",
        )
    )
    failures = []
    for label, ok, detail in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {label}: {detail}", flush=True)
        if not ok:
            failures.append(label.split(" ", 1)[0])
    print(f"[INFO] E with event sourcing on, one more stage costs {with_events['per_stage']:.1f} round trips")
    print(f"[INFO] F while a workflow row is held, without event sourcing: {held_plain}")
    print(f"[INFO] F while a workflow row is held, with event sourcing: {held_events}")
    print(f"[INFO] F all stages first and last, without event sourcing: {fan_plain}")
    print(f"[INFO] F all stages first and last, with event sourcing: {fan_events}")
    if failures:
        print(f"VERDICT: FAIL — {', '.join(failures)}")
        return 1
    print("VERDICT: PASS — one more stage stays within its budget of round trips, direct and behind a delay")
    return 0


if __name__ == "__main__":
    sys.exit(main())
