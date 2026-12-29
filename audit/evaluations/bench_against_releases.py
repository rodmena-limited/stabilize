"""Workflows per second of this checkout against older releases, near and far from PostgreSQL (#170, REQ-15, REQ-16).

Each release runs in its own process with its own database, on chains of three no-op stages in single-tenant
mode with one thread. The releases alternate within a round, so a slow moment of the machine meets all of them.
Each process first runs one chain that is not timed. LABEL=DIRECTORY names a release by its source directory.

    git archive v0.38.0 src migrations | tar -x -C /tmp/v038
    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/bench_against_releases.py \\
        ADDED_MS ROUNDS WORKFLOWS 0.38.0=/tmp/v038/src [LABEL=DIRECTORY ...]
"""

from __future__ import annotations

import json
import logging
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


def _child(dsn: str, workflows: int) -> int:
    logging.basicConfig(level=logging.CRITICAL)
    from bench_common import _registry, _workflow

    from stabilize import Orchestrator, PostgresQueue, PostgresWorkflowStore, QueueProcessor

    store = PostgresWorkflowStore(dsn)
    queue = PostgresQueue(dsn, table_name="queue_messages")
    try:
        orchestrator = Orchestrator(queue, store=store) if _takes_store() else Orchestrator(queue)
        processor = QueueProcessor(queue, store=store, task_registry=_registry())
        taken = [0.0, 0.0]
        for count in (1, workflows):
            chains = [_workflow(3) for _ in range(count)]
            for chain in chains:
                store.store(chain)
                orchestrator.start(chain)
            cpu, begun = time.process_time(), time.perf_counter()
            processor.process_all(timeout=300.0)
            taken = [time.perf_counter() - begun, time.process_time() - cpu]
            unfinished = [c.id for c in chains if store.retrieve(c.id).status.name != "SUCCEEDED"]
            if unfinished:
                raise SystemExit(f"{len(unfinished)} of {count} workflows did not succeed")
        print(json.dumps({"wall": taken[0], "cpu": taken[1]}))
        return 0
    finally:
        queue.close()
        store.close()


def _takes_store() -> bool:
    import inspect

    from stabilize import Orchestrator

    return "store" in inspect.signature(Orchestrator.__init__).parameters


def _run(source: str, *args: str) -> str:
    environment = {**os.environ, "PYTHONPATH": source, "STABILIZE_CIRCUIT_BREAKER_ENABLED": "false"}
    done = subprocess.run([sys.executable, *args], env=environment, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise SystemExit(f"{source}: {' '.join(args[:3])} failed\n{done.stdout[-2000:]}\n{done.stderr[-2000:]}")
    return done.stdout


def main() -> int:
    if sys.argv[1] == "--child":
        return _child(sys.argv[2], int(sys.argv[3]))
    from _backends import dedicated_dsn
    from bench_common import _drop
    from probe_round_trips_per_stage import DelayProxy

    added, rounds, workflows = float(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
    sources = dict(pair.split("=", 1) for pair in sys.argv[4:]) | {"this": str(HERE.parents[1] / "src")}
    databases: dict[str, str] = {}
    reached: dict[str, str] = {}
    proxies = []
    runs: dict[str, list[dict[str, float]]] = {label: [] for label in sources}
    try:
        for number, (label, source) in enumerate(sources.items()):
            dsn = databases[label] = dedicated_dsn(os.environ["STABILIZE_PROBE_DSN"], f"releases_{number}")
            _run(source, "-m", "stabilize.cli.main", "mg-up", "--db-url", dsn)
            reached[label] = dsn
            if added:
                parts = urlsplit(dsn)
                proxy = DelayProxy(parts.hostname or "127.0.0.1", parts.port or 5432, added / 2000)
                proxies.append(proxy)
                netloc = f"{parts.netloc.rpartition('@')[0]}@127.0.0.1:{proxy.start()}"
                reached[label] = urlunsplit(parts._replace(netloc=netloc))
        labels = list(sources)
        for number in range(rounds):
            shift = number % len(labels)
            for label in labels[shift:] + labels[:shift]:
                out = _run(sources[label], str(Path(__file__).resolve()), "--child", reached[label], str(workflows))
                runs[label].append(json.loads(out.strip().splitlines()[-1]))
    finally:
        for proxy in proxies:
            proxy.stop()
        for dsn in databases.values():
            _drop(dsn)
    mine = statistics.median(run["wall"] for run in runs["this"])
    for label, measured in runs.items():
        wall = statistics.median(run["wall"] for run in measured)
        cpu = statistics.median(run["cpu"] for run in measured)
        print(
            f"{label:>8}: {workflows / wall:6.2f} workflows/s, {1000 * cpu / workflows:6.1f} ms CPU a workflow, "
            f"this checkout runs at {wall / mine:.2f} of its rate; "
            f"wall {' '.join(format(run['wall'], '.2f') for run in measured)}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
