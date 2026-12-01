"""A held task lease while a second owner keeps asking for it, on each backend (#140).

A  a second owner asks for a held 3 s lease every 50 ms for 15 s and is refused each time
B  CONTROL: once the holder stops renewing, the second owner is given the lease within the TTL plus 2 s
M  a 1 s lease is held the same way for PROBE_LEASE_MEASURE_SECONDS (default 60). Whether it was lost, the
   longest time between the starts of two renewals and the slowest renewal are printed and are not judged.

    STABILIZE_PROBE_DSN=postgresql://... python audit/evaluations/probe_task_lease_under_contention.py
"""

from __future__ import annotations

import logging
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.CRITICAL)
sys.path.insert(0, str(Path(__file__).parent))

from _backends import backends  # noqa: E402

from stabilize.persistence.task_lease import TaskLeaseManager  # noqa: E402

TTL = 3.0
HOLD = 15.0
TAKEOVER = TTL + 2.0
SHORT_TTL = 1.0
MEASURE = float(os.environ.get("PROBE_LEASE_MEASURE_SECONDS", "60"))
ASK_EVERY = 0.05


class Timed(TaskLeaseManager):
    def __init__(self, store: Any, owner: str, ttl_seconds: float) -> None:
        self.began = time.monotonic()
        self.renewals: list[tuple[float, float, bool]] = []
        super().__init__(store, owner=owner, ttl_seconds=ttl_seconds)

    def renew(self, task_id: str) -> bool:
        started = time.monotonic()
        kept = False
        try:
            kept = super().renew(task_id)
            return kept
        finally:
            self.renewals.append((started - self.began, time.monotonic() - started, kept))


def _ask(other: TaskLeaseManager, task_id: str, seconds: float) -> tuple[int, float | None]:
    asked = 0
    began = time.monotonic()
    while time.monotonic() - began < seconds:
        asked += 1
        if other.acquire(task_id):
            return asked, time.monotonic()
        time.sleep(ASK_EVERY)
    return asked, None


def _spacing(holder: Timed) -> str:
    starts = [0.0, *(started for started, _, _ in holder.renewals)]
    apart = max((later - earlier for earlier, later in zip(starts, starts[1:], strict=False)), default=0.0)
    slowest = max((took for _, took, _ in holder.renewals), default=0.0)
    return f"{len(holder.renewals)} renewals, at most {apart:.2f} s apart, the slowest took {slowest:.2f} s"


def _release(task_id: str, *managers: TaskLeaseManager) -> None:
    for manager in managers:
        manager.release(task_id)
        manager.close()


def _held_and_handed_over(name: str, store: Any) -> list[tuple[bool, str]]:
    task_id = f"contended-{uuid.uuid4().hex[:8]}"
    holder = Timed(store, "holder", TTL)
    other = TaskLeaseManager(store, owner="other", ttl_seconds=TTL)
    try:
        first = holder.acquire(task_id)
        asked, given = _ask(other, task_id, HOLD)
        outcome = "was refused each time" if given is None else f"was given it after {given - holder.began:.2f} s"
        out = [
            (
                first and given is None,
                f"A {name}: another owner asked {asked} times in {HOLD:.0f} s for a held {TTL:.0f} s lease and "
                f"{outcome}; {_spacing(holder)}",
            )
        ]
        holder.close()
        stopped = time.monotonic()
        _, given = _ask(other, task_id, TAKEOVER)
        outcome = (
            f"was still refused {TAKEOVER:.0f} s later"
            if given is None
            else f"was given the lease {given - stopped:.2f} s later"
        )
        out.append((given is not None, f"B CONTROL {name}: after the holder stopped renewing, another owner {outcome}"))
        return out
    finally:
        _release(task_id, other, holder)


def _measured(name: str, store: Any) -> str:
    task_id = f"measured-{uuid.uuid4().hex[:8]}"
    holder = Timed(store, "holder", SHORT_TTL)
    other = TaskLeaseManager(store, owner="other", ttl_seconds=SHORT_TTL)
    try:
        holder.acquire(task_id)
        asked, given = _ask(other, task_id, MEASURE)
        if given is None:
            outcome = "was not lost"
        else:
            lost_at = given - holder.began
            before = [
                (round(started, 2), round(took, 2), kept)
                for started, took, kept in holder.renewals
                if started < lost_at
            ][-5:]
            outcome = f"was lost after {lost_at:.2f} s; the renewals before that (started at, took, kept): {before}"
        return (
            f"M {name}: a {SHORT_TTL:.0f} s lease asked for {asked} times in {MEASURE:.0f} s {outcome}; "
            f"{_spacing(holder)}"
        )
    finally:
        _release(task_id, other, holder)


def main() -> int:
    failures = 0
    for name, factory in backends():
        if factory is None:
            print(f"[SKIP] {name}: no PostgreSQL available", flush=True)
            continue
        with factory() as (store, _queue):
            for ok, detail in _held_and_handed_over(name, store):
                print(f"[{'PASS' if ok else 'FAIL'}] {detail}", flush=True)
                failures += 0 if ok else 1
            print(f"[MEASURED] {_measured(name, store)}", flush=True)
    if failures:
        print(f"VERDICT: FAIL - {failures} checks failed")
        return 1
    print("VERDICT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
