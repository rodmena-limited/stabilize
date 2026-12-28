"""At which distance to PostgreSQL the framed transaction start (STABILIZE_PG_PIPELINE) pays (#170, REQ-15, REQ-16).

One thread runs chains of three no-op stages, in single-tenant mode, where framing saves one round trip for a
transaction, and in tenancy mode, where it saves two. Each mode runs on the direct connection and through a TCP
proxy that adds a delay. The switch alternates within each round, so a slow moment of the machine meets both.
Nothing is judged here. It prints the median wall and CPU time of a message and the quotient on/off.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/bench_framing_distance.py [ROUNDS] [WORKFLOWS]
"""

from __future__ import annotations

import json
import logging
import os
import statistics
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

logging.basicConfig(level=logging.CRITICAL)
os.environ.setdefault("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from bench_common import TENANT, _cli, _drop, _registry, _workflow  # noqa: E402
from probe_round_trips_per_stage import DelayProxy  # noqa: E402

SWITCH = "STABILIZE_PG_PIPELINE"
ADDED_MS = (None, 0.0, 0.5, 1.0, 2.0, 5.0)


def _database(tenancy: bool) -> str:
    from _backends import dedicated_dsn

    dsn = dedicated_dsn(os.environ["STABILIZE_PROBE_DSN"], f"framing_{'t' if tenancy else 's'}")
    _cli("mg-up", "--db-url", dsn)
    if tenancy:
        _cli("mg-tenancy", "enable", "--db-url", dsn)
    return dsn


def _round_trip_ms(dsn: str) -> float:
    import psycopg

    with psycopg.connect(dsn, autocommit=True) as conn:
        taken = []
        for _ in range(50):
            begun = time.perf_counter()
            conn.execute("SELECT 1")
            taken.append(time.perf_counter() - begun)
    return 1000 * statistics.median(taken)


def _once(dsn: str, tenant: str, workflows: int) -> tuple[float, float]:
    from stabilize import Orchestrator, PostgresQueue, PostgresWorkflowStore, QueueProcessor

    store = PostgresWorkflowStore(dsn, tenant=tenant)
    queue = PostgresQueue(dsn, table_name="queue_messages", tenant=tenant)
    try:
        orchestrator = Orchestrator(queue, store=store)
        for _ in range(workflows):
            workflow = _workflow(3)
            store.store(workflow)
            orchestrator.start(workflow)
        processor = QueueProcessor(queue, store=store, task_registry=_registry())
        cpu, begun = time.process_time(), time.perf_counter()
        handled = processor.process_all(timeout=300.0)
        wall, cpu = time.perf_counter() - begun, time.process_time() - cpu
        return 1000 * wall / handled, 1000 * cpu / handled
    finally:
        queue.close()
        store.close()


def _median(runs: list[tuple[float, float]], index: int) -> float:
    return round(statistics.median(run[index] for run in runs), 2)


def main() -> int:
    import psycopg

    import stabilize

    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    workflows = int(sys.argv[2]) if len(sys.argv) > 2 else 12
    driver = psycopg.pq.__impl__
    print(f"stabilize {stabilize.__version__}, psycopg {psycopg.__version__} ({driver})", flush=True)
    rows: list[dict[str, Any]] = []
    for tenancy in (False, True):
        dsn = _database(tenancy)
        for added in ADDED_MS:
            proxy = None
            reached = dsn
            if added is not None:
                parts = urlsplit(dsn)
                proxy = DelayProxy(parts.hostname or "127.0.0.1", parts.port or 5432, added / 2000)
                login = parts.netloc.rpartition("@")[0]
                netloc = f"{login}@127.0.0.1:{proxy.start()}" if login else f"127.0.0.1:{proxy.start()}"
                reached = urlunsplit(parts._replace(netloc=netloc))
            runs: dict[str, list[tuple[float, float]]] = {"1": [], "0": []}
            try:
                distance = _round_trip_ms(reached)
                for number in range(rounds):
                    for setting in ("1", "0") if number % 2 == 0 else ("0", "1"):
                        os.environ[SWITCH] = setting
                        runs[setting].append(_once(reached, TENANT if tenancy else "", workflows))
            finally:
                if proxy is not None:
                    proxy.stop()
            row = {
                "mode": "tenancy" if tenancy else "single",
                "round_trip_ms": round(distance, 2),
                "through": "direct" if added is None else f"proxy +{added} ms",
                "wall_on": _median(runs["1"], 0),
                "wall_off": _median(runs["0"], 0),
                "cpu_on": _median(runs["1"], 1),
                "cpu_off": _median(runs["0"], 1),
            }
            row["wall_on/off"] = round(row["wall_on"] / row["wall_off"], 3)
            rows.append(row)
            print(json.dumps(row), flush=True)
        _drop(dsn)
    print("FRAMING " + json.dumps({"driver": driver, "rows": rows}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
