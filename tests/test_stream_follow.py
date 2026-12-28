"""A followed workflow: what other processes stored arrives, each event once and in order."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

import pytest

from stabilize import Workflow
from stabilize.events import SqliteEventStore, configure_event_sourcing, reset_event_recorder
from stabilize.events.base import EntityType, Event, EventType
from stabilize.events.bus import get_event_bus
from stabilize.streaming import WorkflowStream, emit_progress
from tests.flow_engine import stage


@pytest.fixture
def store(tmp_path: Path) -> Any:
    yield SqliteEventStore(f"sqlite:///{tmp_path / 'events.db'}", create_tables=True)
    reset_event_recorder()


def _event(kind: EventType, n: int = 0) -> Event:
    return Event(event_type=kind, entity_type=EntityType.WORKFLOW, entity_id="w", workflow_id="w", data={"n": n})


def _write(store: Any, *events: Event, publish: bool = False, pause: float = 0.0) -> threading.Thread:
    def write() -> None:
        time.sleep(0.2)
        for event in events:
            stored = store.append(event)
            if publish:
                get_event_bus().publish(stored)
            time.sleep(pause)

    thread = threading.Thread(target=write)
    thread.start()
    return thread


@pytest.mark.parametrize("publish", [False, True])
@pytest.mark.parametrize("history", [False, True])
def test_each_stored_event_arrives_once_and_in_order(store: Any, publish: bool, history: bool) -> None:
    store.append(_event(EventType.WORKFLOW_STARTED, 1))
    late = [_event(EventType.CUSTOM, n) for n in range(2, 9)] + [_event(EventType.WORKFLOW_COMPLETED, 9)]
    writer = _write(store, *late, publish=publish, pause=0.03)
    items = list(WorkflowStream("w", event_store=store).follow(include_history=history, timeout=5))
    writer.join()
    assert [i.data["n"] for i in items] == list(range(1 if history else 2, 10))
    assert [i.source for i in items] == (["replay"] if history else []) + ["live"] * 8


def test_an_event_that_commits_late_still_arrives(store: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    early = store.append(_event(EventType.CUSTOM, 1))
    store.append(_event(EventType.CUSTOM, 2))
    read = store.get_events_for_workflow
    hidden_until = time.monotonic() + 0.6

    def without_early(workflow_id: str, from_sequence: int = 0) -> list[Event]:
        found: list[Event] = read(workflow_id, from_sequence)
        return [e for e in found if e.event_id != early.event_id or time.monotonic() > hidden_until]

    monkeypatch.setattr(store, "get_events_for_workflow", without_early)
    items = list(WorkflowStream("w", event_store=store).follow(include_history=True, timeout=1.5))
    assert [i.data["n"] for i in items] == [2, 1]


def test_a_quiet_stream_ends_after_its_timeout(store: Any) -> None:
    began = time.monotonic()
    assert list(WorkflowStream("w", event_store=store).follow(timeout=0.5)) == []
    assert 0.4 < time.monotonic() - began < 3


def _running() -> Workflow:
    return Workflow.create(application="t", name="w", stages=[stage("a", "mark")])


@pytest.mark.parametrize("durable", [True, False])
def test_progress_is_stored_unless_it_is_asked_not_to_be(store: Any, durable: bool) -> None:
    configure_event_sourcing(store)
    workflow = _running()
    heard: list[str] = []
    with WorkflowStream(workflow.id, event_store=store) as stream:
        stream.on_event(lambda item: heard.append(item.data["message"]))
        emit_progress(workflow.stages[0], "half way", durable=durable, percent=50)
        stored = [i.data for i in stream.replay()]
    assert heard == ["half way"]
    assert [d["percent"] for d in stored] == ([50] if durable else [])


def test_progress_that_cannot_be_stored_does_not_fail_the_task(store: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    configure_event_sourcing(store)
    workflow = _running()

    def refused(*_args: Any, **_kw: Any) -> None:
        raise RuntimeError("disk full")

    monkeypatch.setattr(store, "append", refused)
    heard: list[str] = []
    with WorkflowStream(workflow.id, tenant="") as stream:
        stream.on_event(lambda item: heard.append(item.data["message"]))
        emit_progress(workflow.stages[0], "half way")
    assert heard == ["half way"]
