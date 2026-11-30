"""A task lease stays held while its holder holds it, past the TTL (#136), on a SQLite file.

A  a lease taken with a 3 s TTL and not released cannot be taken by another owner 4 s later
B  CONTROL: a released lease can be taken by another owner at once
C  CONTROL: a second owner cannot take a lease inside its TTL

  python audit/evaluations/probe_task_lease_renewal.py
"""

from __future__ import annotations

import logging
import sys
import time
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _file_engine import Engine, main  # noqa: E402

from stabilize.persistence.task_lease import TaskLeaseManager  # noqa: E402

TTL = 3.0
HELD = 4.0


def _pair(engine: Engine) -> tuple[Any, Any]:
    holder = TaskLeaseManager(engine.store, owner="holder", ttl_seconds=TTL)
    other = TaskLeaseManager(engine.store, owner="other", ttl_seconds=TTL)
    return holder, other


def _close(*managers: Any) -> None:
    for manager in managers:
        close = getattr(manager, "close", None)
        if callable(close):
            close()


def check_a(engine: Engine) -> tuple[bool, str]:
    holder, other = _pair(engine)
    try:
        first = holder.acquire("task-a")
        time.sleep(HELD)
        taken = other.acquire("task-a")
    finally:
        holder.release("task-a")
        other.release("task-a")
        _close(holder, other)
    return first and not taken, f"holder acquired {first}; another owner acquired it {HELD} s later: {taken}"


def check_b(engine: Engine) -> tuple[bool, str]:
    holder, other = _pair(engine)
    try:
        holder.acquire("task-b")
        holder.release("task-b")
        taken = other.acquire("task-b")
    finally:
        other.release("task-b")
        _close(holder, other)
    return taken, f"another owner acquired a released lease: {taken}"


def check_c(engine: Engine) -> tuple[bool, str]:
    holder, other = _pair(engine)
    try:
        holder.acquire("task-c")
        taken = other.acquire("task-c")
    finally:
        holder.release("task-c")
        _close(holder, other)
    return not taken, f"another owner acquired a held lease inside its TTL: {taken}"


CHECKS = [
    ("A a held lease is still held after its TTL has passed", check_a),
    ("B CONTROL a released lease can be taken", check_b),
    ("C CONTROL a held lease cannot be taken inside its TTL", check_c),
]

if __name__ == "__main__":
    main(CHECKS, {})
