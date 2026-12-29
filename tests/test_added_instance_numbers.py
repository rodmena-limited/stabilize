"""The numbers of the instances that a dynamic multi-instance stage takes at run time."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests.audit_support import drive, start
from tests.dynamic_instance_support import JOIN, RELEASED, RUNS, add, by_ref, held, processor, reset

COUNT = "_mi_instance_count"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    reset()


def _refs(numbers: list[int]) -> list[str]:
    return [f"mi_instance_{n}" for n in numbers]


def _adder(how: str, repository: WorkflowStore, queue: Queue, wf: Any, parent: Any) -> Callable[[], None]:
    if how == "message":
        return lambda: add(queue, wf, parent)
    orchestrator = Orchestrator(queue, store=repository)
    return lambda: orchestrator.add_multi_instance(wf.id, parent.id) and None


def _finish(repository: WorkflowStore, queue: Queue, wf: Any, numbers: list[int]) -> None:
    engine = processor(repository, queue)
    drive(engine, repository, wf.id, timeout=4, idle=0.5)
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=10, idle=1.5)
    stages = by_ref(repository, wf.id)
    assert done.status == WorkflowStatus.SUCCEEDED, {ref: one.status.name for ref, one in stages.items()}
    assert sorted(s.ref_id for s in done.stages if "_instance_" in s.ref_id) == _refs(numbers)
    assert dict.fromkeys(_refs(numbers), 1) == RUNS
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", *_refs(numbers)}
    assert [stages[ref].context["_mi_instance_index"] for ref in _refs(numbers)] == numbers


@pytest.mark.parametrize("how", ["message", "call"])
@pytest.mark.parametrize(("initial", "numbers"), [(0, [1, 2, 3]), (1, [0, 1, 2, 3]), (2, [0, 1, 2, 3, 4])])
def test_added_instances_go_on_after_the_initial_ones(
    repository: WorkflowStore, queue: Queue, initial: int, numbers: list[int], how: str
) -> None:
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=initial)
    wf = start(repository, queue, [parent, *built])
    drive(processor(repository, queue), repository, wf.id, timeout=2, idle=0.5)
    more = _adder(how, repository, queue, wf, parent)
    for _ in range(3):
        more()
    _finish(repository, queue, wf, numbers)
    assert by_ref(repository, wf.id)["mi"].context[COUNT] == initial + 3


@pytest.mark.parametrize("how", ["message", "call"])
def test_a_workflow_that_an_earlier_release_added_instances_to_gets_no_second_one_of_a_name(
    repository: WorkflowStore, queue: Queue, how: str
) -> None:
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=1)
    added = StageExecution.create(
        type="work",
        name="mi [instance 2]",
        ref_id="mi_instance_2",
        context={"_mi_parent_ref_id": "mi", "_mi_instance_index": 2, "_mi_dynamic": True},
        requisite_stage_ref_ids={"mi"},
    )
    built[-1].requisite_stage_ref_ids = {*built[-1].requisite_stage_ref_ids, "mi_instance_2"}
    parent.context[COUNT] = 2
    wf = start(repository, queue, [parent, *built, added])
    drive(processor(repository, queue), repository, wf.id, timeout=2, idle=0.5)
    more = _adder(how, repository, queue, wf, parent)
    for _ in range(2):
        more()
    _finish(repository, queue, wf, [0, 2, 3, 4])
