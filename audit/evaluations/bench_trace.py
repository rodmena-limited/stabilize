"""Every database round trip of one one-stage workflow on the synchronous path, in tenancy mode (#117).

Round trips are counted from libpq's protocol trace (one per frontend Query or Sync message, see tests/wire.py).
The statements listed under each message are the ones psycopg was asked to execute while it was handled.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/bench_trace.py [--json trace.json]
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from bench_common import TENANT, _drop, _registry, _tenancy_database, _workflow  # noqa: E402

from tests.wire import Wire  # noqa: E402


def _head(query: Any) -> str:
    text = query.decode() if isinstance(query, bytes) else str(query)
    return re.sub(r"\s+", " ", text).strip()[:110]


def trace(dsn: str, wire: Wire) -> dict[str, Any]:
    import psycopg

    from stabilize import Orchestrator, QueueProcessor
    from stabilize.persistence.pool_options import PoolOptions
    from stabilize.persistence.postgres import PostgresWorkflowStore
    from stabilize.queue import PostgresQueue
    from stabilize.queue.messages import get_message_type_name

    options = PoolOptions(on_borrow=wire.on_borrow)
    store = PostgresWorkflowStore(dsn, tenant=TENANT, options=options)
    queue = PostgresQueue(dsn, table_name="queue_messages", tenant=TENANT, options=options)
    processor = QueueProcessor(queue, store=store, task_registry=_registry())
    phases: list[dict[str, Any]] = []
    real_execute = psycopg.Cursor.execute
    real_handle = processor._handle_message

    def enter(name: str) -> None:
        if phases:
            phases[-1]["wire"] = wire.cut()
        phases.append({"name": name, "statements": [], "wire": []})

    def execute(cursor: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
        if phases:
            phases[-1]["statements"].append(_head(query))
        return real_execute(cursor, query, *args, **kwargs)

    def handle(message: Any) -> Any:
        name = get_message_type_name(message)
        enter(name)
        try:
            return real_handle(message)
        finally:
            enter(f"after {name}")

    def run(record: bool) -> None:
        workflow = _workflow(1)
        store.store(workflow)
        Orchestrator(queue, store=store).start(workflow)
        wire.cut()
        if record:
            phases.clear()
            enter("before the first message")
        processor.process_all(timeout=60.0)

    psycopg.Cursor.execute = execute  # type: ignore[method-assign]
    processor._handle_message = handle  # type: ignore[method-assign]
    try:
        run(record=False)
        run(record=True)
        phases[-1]["wire"] = wire.cut()
    finally:
        psycopg.Cursor.execute = real_execute  # type: ignore[method-assign]
    queue.close()
    store.close()
    messages = sum(1 for phase in phases if not phase["name"].startswith(("after ", "before ")))
    trips = sum(len(phase["wire"]) for phase in phases)
    statements = sum(len(phase["statements"]) for phase in phases)
    return {
        "round_trips": trips,
        "statements": statements,
        "messages": messages,
        "round_trips_per_message": round(trips / messages, 2) if messages else None,
        "statements_per_message": round(statements / messages, 2) if messages else None,
        "phases": phases,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json")
    args = parser.parse_args()
    dsn = _tenancy_database()
    with tempfile.TemporaryDirectory() as directory:
        wire = Wire(f"{directory}/wire.log")
        try:
            result = trace(dsn, wire)
        finally:
            wire.close()
            _drop(dsn)
    for phase in result["phases"]:
        sent = phase["wire"]
        print(f"--- {phase['name']}: {len(sent)} round trips, {len(phase['statements'])} statements", flush=True)
        for statement in phase["statements"]:
            print(f"    statement  {statement}", flush=True)
        print(f"    wire       {' | '.join(text[:28] for text in sent)}", flush=True)
    print(
        f"ROUND TRIPS: {result['round_trips']} for {result['messages']} messages, "
        f"{result['round_trips_per_message']} per message; "
        f"STATEMENTS: {result['statements']}, {result['statements_per_message']} per message",
        flush=True,
    )
    if args.json:
        Path(args.json).write_text(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
