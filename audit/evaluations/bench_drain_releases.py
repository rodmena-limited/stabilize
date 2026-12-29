"""Workflows per second that one threaded processor completes, for several installed releases (#181).

All workflows have one no-op stage. They are stored and started first, under a tenant in tenancy mode, and then one
processor with WORKERS threads completes them. Each release runs in its own process with its own database. The
releases take turns, and the order moves on by one in each round.

The last round of each release is traced: it prints the waits for PostgreSQL by statement, with their number and
their time for each workflow. A traced run is slower and is not part of the rates.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/bench_drain_releases.py \\
        ROUNDS WORKFLOWS WORKERS 0.41.0=/venv41/bin/python [LABEL=PYTHON ...]
"""

from __future__ import annotations

import collections
import json
import logging
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

SHOWN = 24


class Waits:
    """How often and how long the threads of this process waited for PostgreSQL, by statement."""

    def __init__(self) -> None:
        self.number: collections.Counter[str] = collections.Counter()
        self.seconds: collections.Counter[str] = collections.Counter()
        self._now = threading.local()
        self._lock = threading.Lock()

    def install(self) -> None:
        import psycopg

        execute, wait = psycopg.Cursor.execute, psycopg.Connection.wait
        commit, rollback = psycopg.Connection.commit, psycopg.Connection.rollback

        def named(call: Any, name: Any) -> Any:
            def run(this: Any, *args: Any, **kwargs: Any) -> Any:
                self._now.name = name(args)
                return call(this, *args, **kwargs)

            return run

        def timed(this: Any, *args: Any, **kwargs: Any) -> Any:
            begun = time.perf_counter()
            try:
                return wait(this, *args, **kwargs)
            finally:
                taken = time.perf_counter() - begun
                who = "poll" if "poll" in threading.current_thread().name.lower() else "work"
                key = f"{who} {getattr(self._now, 'name', '?')}"
                with self._lock:
                    self.number[key] += 1
                    self.seconds[key] += taken

        def text(args: Any) -> str:
            query = args[0].decode() if isinstance(args[0], bytes) else str(args[0])
            return " ".join(query.split())[:90]

        psycopg.Cursor.execute = named(execute, text)
        psycopg.Connection.commit = named(commit, lambda _args: "COMMIT")
        psycopg.Connection.rollback = named(rollback, lambda _args: "ROLLBACK")
        psycopg.Connection.wait = timed

    def clear(self) -> None:
        with self._lock:
            self.number.clear()
            self.seconds.clear()


def _child(dsn: str, workflows: int, workers: int, traced: bool) -> int:
    logging.basicConfig(level=logging.CRITICAL)
    waits = Waits()
    if traced:
        waits.install()
    from bench_common import _await_all, _parts, _processor, _workflow

    from stabilize import Orchestrator, __version__

    store, queue = _parts(dsn)
    result: dict[str, Any] = {"version": __version__}
    try:
        orchestrator = Orchestrator(queue, store=store)
        for count in (workers, workflows):
            flows = [_workflow() for _ in range(count)]
            for flow in flows:
                store.store(flow)
                orchestrator.start(flow)
            processor = _processor(store, queue, workers, 50)
            waits.clear()
            cpu, begun = time.process_time(), time.monotonic()
            processor.start()
            ended = _await_all(store, queue, [flow.id for flow in flows], 300.0)
            result |= {"wall": ended - begun, "cpu": time.process_time() - cpu}
            result["waits"] = [[key, number, waits.seconds[key]] for key, number in waits.number.items()]
            processor.stop()
        print(json.dumps(result))
        return 0
    finally:
        queue.close()
        store.close()


def _run(python: str, *args: str) -> str:
    done = subprocess.run([python, *args], capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise SystemExit(f"{python}: {' '.join(args[:3])} failed\n{done.stdout[-2000:]}\n{done.stderr[-2000:]}")
    return done.stdout


def _show(label: str, traced: dict[str, Any], workflows: int) -> None:
    rows = sorted(traced["waits"], key=lambda row: -row[2])
    number, seconds = sum(row[1] for row in rows), sum(row[2] for row in rows)
    print(f"\n{label}: {number / workflows:.1f} waits and {1000 * seconds / workflows:.1f} ms of waiting a workflow")
    for key, count, taken in rows[:SHOWN]:
        print(
            f"  {count / workflows:6.2f} x {1000 * taken / count:7.2f} ms = {1000 * taken / workflows:6.2f} ms  {key}"
        )


def main() -> int:
    if sys.argv[1] == "--child":
        return _child(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5] == "traced")
    from _backends import dedicated_dsn
    from bench_common import _drop

    rounds, workflows, workers = (int(value) for value in sys.argv[1:4])
    pythons = dict(pair.split("=", 1) for pair in sys.argv[4:])
    labels, me = list(pythons), str(Path(__file__).resolve())
    databases: dict[str, str] = {}
    runs: dict[str, list[dict[str, Any]]] = {label: [] for label in labels}
    traces: dict[str, dict[str, Any]] = {}
    try:
        for number, label in enumerate(labels):
            dsn = databases[label] = dedicated_dsn(os.environ["STABILIZE_PROBE_DSN"], f"drain_{number}")
            _run(pythons[label], "-m", "stabilize.cli.main", "mg-up", "--db-url", dsn)
            _run(pythons[label], "-m", "stabilize.cli.main", "mg-tenancy", "enable", "--db-url", dsn)
        for number in range(rounds + 1):
            shift = number % len(labels)
            kind = "plain" if number < rounds else "traced"
            for label in labels[shift:] + labels[:shift]:
                out = _run(pythons[label], me, "--child", databases[label], str(workflows), str(workers), kind)
                run = json.loads(out.strip().splitlines()[-1])
                if kind == "traced":
                    traces[label] = run
                else:
                    runs[label].append(run)
                rate = workflows / run["wall"]
                print(f"round {number + 1} {kind} {label}: {rate:.1f}/s, {1000 * run['cpu'] / workflows:.1f} ms CPU")
    finally:
        for dsn in databases.values():
            _drop(dsn)
    first = [run["wall"] for run in runs[labels[0]]]
    print()
    for label in labels:
        walls = [run["wall"] for run in runs[label]]
        faster = sum(mine < other for mine, other in zip(walls, first, strict=True))
        cpu = statistics.median(run["cpu"] for run in runs[label])
        rate = workflows / statistics.median(walls)
        print(
            f"{label:>10} ({runs[label][0]['version']}): median {rate:6.2f} workflows/s, "
            f"{1000 * cpu / workflows:5.1f} ms CPU a workflow, faster than {labels[0]} in {faster} of {rounds}"
        )
    for label in labels:
        _show(label, traces[label], workflows)
    return 0


if __name__ == "__main__":
    sys.exit(main())
