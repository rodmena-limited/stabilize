"""Every database round trip of one one-stage workflow on the synchronous path, in tenancy mode (#117).

Prints each statement and each COMMIT or ROLLBACK that reaches the server, under the message being handled
when it was sent, then the count per message and the mean per message.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/bench_trace.py [--json trace.json]
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

from bench_common import _drop, _parts, _registry, _tenancy_database, _workflow  # noqa: E402


def _head(query: Any) -> str:
    text = query.decode() if isinstance(query, bytes) else str(query)
    return re.sub(r"\s+", " ", text).strip()[:110]


def trace(dsn: str) -> dict[str, Any]:
    import psycopg

    from stabilize import Orchestrator, QueueProcessor
    from stabilize.queue.messages import get_message_type_name

    store, queue = _parts(dsn)
    processor = QueueProcessor(queue, store=store, task_registry=_registry())
    trips: list[tuple[str, str, str]] = []
    phase = ["warm-up"]
    real_execute = psycopg.Cursor.execute
    real_commit = psycopg.Connection.commit
    real_rollback = psycopg.Connection.rollback
    real_handle = processor._handle_message
    idle = psycopg.pq.TransactionStatus.IDLE

    def execute(cursor: Any, query: Any, *args: Any, **kwargs: Any) -> Any:
        trips.append((phase[0], "execute", _head(query)))
        return real_execute(cursor, query, *args, **kwargs)

    def commit(conn: Any) -> None:
        if conn.info.transaction_status != idle:
            trips.append((phase[0], "commit", "COMMIT"))
        real_commit(conn)

    def rollback(conn: Any) -> None:
        if conn.info.transaction_status != idle:
            trips.append((phase[0], "rollback", "ROLLBACK"))
        real_rollback(conn)

    def handle(message: Any) -> Any:
        phase[0] = get_message_type_name(message)
        try:
            return real_handle(message)
        finally:
            phase[0] = f"after {phase[0]}"

    def run(record: bool) -> None:
        workflow = _workflow(1)
        store.store(workflow)
        Orchestrator(queue, store=store).start(workflow)
        phase[0] = "before the first message"
        if record:
            trips.clear()
        processor.process_all(timeout=60.0)

    psycopg.Cursor.execute = execute  # type: ignore[method-assign]
    psycopg.Connection.commit = commit  # type: ignore[method-assign]
    psycopg.Connection.rollback = rollback  # type: ignore[method-assign]
    processor._handle_message = handle  # type: ignore[method-assign]
    try:
        run(record=False)
        run(record=True)
    finally:
        psycopg.Cursor.execute = real_execute  # type: ignore[method-assign]
        psycopg.Connection.commit = real_commit  # type: ignore[method-assign]
        psycopg.Connection.rollback = real_rollback  # type: ignore[method-assign]
    queue.close()
    store.close()
    per_phase: dict[str, int] = {}
    for name, _, _ in trips:
        per_phase[name] = per_phase.get(name, 0) + 1
    messages = sum(1 for name in per_phase if not name.startswith(("after ", "before ")))
    return {
        "round_trips": len(trips),
        "messages": messages,
        "per_message": round(len(trips) / messages, 2) if messages else None,
        "per_phase": per_phase,
        "trips": trips,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json")
    args = parser.parse_args()
    dsn = _tenancy_database()
    try:
        result = trace(dsn)
    finally:
        _drop(dsn)
    last = None
    for name, kind, text in result["trips"]:
        if name != last:
            print(f"--- {name} ({result['per_phase'][name]})", flush=True)
            last = name
        print(f"    {kind:8} {text}", flush=True)
    print(
        f"ROUND TRIPS: {result['round_trips']} for {result['messages']} messages, "
        f"{result['per_message']} per message",
        flush=True,
    )
    if args.json:
        Path(args.json).write_text(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
