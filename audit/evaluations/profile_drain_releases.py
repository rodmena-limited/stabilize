"""The CPU time of a workflow by function, for several installed releases (#181).

One thread completes WORKFLOWS workflows with one no-op stage each, stored and started first, under a tenant in
tenancy mode. The profiler counts CPU time of the process, so waits for PostgreSQL are left out. Its own cost is
part of each call, and the times are therefore good for comparing releases and not as absolute numbers.

For each release after the first one it prints the calls and the time a workflow by package, and the functions
whose time has grown most.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/profile_drain_releases.py \\
        WORKFLOWS 0.41.0=/venv41/bin/python [LABEL=PYTHON ...]
"""

from __future__ import annotations

import collections
import cProfile
import json
import logging
import os
import re
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

SHOWN = 45
Row = tuple[float, float]


def _place(file: str, name: str) -> str:
    short = re.sub(r"^.*/(site-packages|src|lib/python3\.\d+)/", "", file)
    return f"{short}:{name}"


def _child(dsn: str, workflows: int) -> int:
    logging.basicConfig(level=logging.CRITICAL)
    from bench_common import _parts, _processor, _workflow

    from stabilize import Orchestrator, WorkflowStatus, __version__

    store, queue = _parts(dsn)
    profiler = cProfile.Profile(time.process_time)
    try:
        orchestrator = Orchestrator(queue, store=store)
        for count in (10, workflows):
            flows = [_workflow() for _ in range(count)]
            for flow in flows:
                store.store(flow)
                orchestrator.start(flow)
            processor = _processor(store, queue, 1, 50)
            if count == workflows:
                profiler.enable()
            processor.process_all(timeout=300.0)
            profiler.disable()
            left = [flow.id for flow in flows if store.retrieve(flow.id).status != WorkflowStatus.SUCCEEDED]
            if left:
                raise SystemExit(f"{len(left)} of {count} workflows have not succeeded")
        table: dict[str, list[float]] = collections.defaultdict(lambda: [0.0, 0.0])
        for entry in profiler.getstats():
            code = entry.code
            place = code if isinstance(code, str) else _place(code.co_filename, code.co_qualname)
            row = table[f"builtin:{place}" if isinstance(code, str) else place]
            row[0] += entry.callcount / workflows
            row[1] += 1000 * entry.inlinetime / workflows
        print(json.dumps({"version": __version__, "table": table}))
        return 0
    finally:
        queue.close()
        store.close()


def _package(place: str) -> str:
    return place.split(":")[0].split("/")[0]


def _sums(table: dict[str, Row]) -> dict[str, Row]:
    sums: dict[str, list[float]] = collections.defaultdict(lambda: [0.0, 0.0])
    for place, (calls, taken) in table.items():
        for key in (_package(place), "all"):
            sums[key][0] += calls
            sums[key][1] += taken
    return {key: (row[0], row[1]) for key, row in sums.items()}


def _compare(first: str, label: str, before: dict[str, Row], after: dict[str, Row]) -> None:
    print(f"\n=== {label} against {first}: calls and ms of CPU a workflow, under the profiler")
    old, new = _sums(before), _sums(after)
    for key in sorted(new, key=lambda key: -new[key][1])[:9]:
        was, now = old.get(key, (0.0, 0.0)), new[key]
        print(f"  {key:<14} {was[0]:9.1f} -> {now[0]:9.1f} calls {was[1]:8.3f} -> {now[1]:8.3f} ms")
    grown = {
        place: (
            after.get(place, (0.0, 0.0))[0] - before.get(place, (0.0, 0.0))[0],
            after.get(place, (0.0, 0.0))[1] - before.get(place, (0.0, 0.0))[1],
        )
        for place in {*before, *after}
    }
    for place in sorted(grown, key=lambda place: -grown[place][1])[:SHOWN]:
        calls, taken = grown[place]
        print(f"  {taken:+8.3f} ms {calls:+8.1f} calls (now {after.get(place, (0.0, 0.0))[0]:7.1f})  {place}")
    print("  the functions whose time has shrunk most:")
    for place in sorted(grown, key=lambda place: grown[place][1])[:10]:
        calls, taken = grown[place]
        print(f"  {taken:+8.3f} ms {calls:+8.1f} calls (now {after.get(place, (0.0, 0.0))[0]:7.1f})  {place}")


def main() -> int:
    if sys.argv[1] == "--child":
        return _child(sys.argv[2], int(sys.argv[3]))
    from _backends import dedicated_dsn
    from bench_common import _drop
    from bench_drain_releases import _run

    workflows, me = int(sys.argv[1]), str(Path(__file__).resolve())
    tables: dict[str, dict[str, Row]] = {}
    for number, pair in enumerate(sys.argv[2:]):
        label, python = pair.split("=", 1)
        dsn = dedicated_dsn(os.environ["STABILIZE_PROBE_DSN"], f"profile_{number}")
        try:
            _run(python, "-m", "stabilize.cli.main", "mg-up", "--db-url", dsn)
            _run(python, "-m", "stabilize.cli.main", "mg-tenancy", "enable", "--db-url", dsn)
            told = json.loads(_run(python, me, "--child", dsn, str(workflows)).strip().splitlines()[-1])
        finally:
            _drop(dsn)
        tables[label] = {place: (row[0], row[1]) for place, row in told["table"].items()}
        calls = sum(row[0] for row in tables[label].values())
        print(f"{label}: stabilize {told['version']}, {calls:.0f} calls a workflow")
    first = next(iter(tables))
    for label in list(tables)[1:]:
        _compare(first, label, tables[first], tables[label])
    return 0


if __name__ == "__main__":
    sys.exit(main())
