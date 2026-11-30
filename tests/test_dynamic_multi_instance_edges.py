from __future__ import annotations

from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution
from stabilize.dag.readiness import PredicatePhase, evaluate_readiness
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests.audit_support import drive, stage, start
from tests.dynamic_instance_support import JOIN, RELEASED, RUNS, add, by_ref, held, processor, reset


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    reset()


@pytest.mark.parametrize("last", ["parent", "instance"])
def test_without_a_join_the_workflow_completes_whichever_of_parent_and_instance_finishes_last(
    repository: WorkflowStore, queue: Queue, last: str
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="gated", initial_count=0)
    wf = start(repository, queue, [parent])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    add(queue, wf, parent)
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    first, second = ("mi_instance_1", "mi") if last == "parent" else ("mi", "mi_instance_1")
    RELEASED.add((wf.id, first))
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    RELEASED.add((wf.id, second))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    statuses = {ref: s.status.name for ref, s in by_ref(repository, wf.id).items()}
    assert statuses == {"mi": "SUCCEEDED", "mi_instance_1": "SUCCEEDED"}
    assert done.status == WorkflowStatus.SUCCEEDED, (
        f"every stage is complete and the workflow is {done.status.name} (last to finish: {last})"
    )


def test_a_restarted_succeeded_stage_whose_downstream_already_ran_completes_the_workflow_again(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    wf = start(repository, queue, [held("first"), stage("second", ["mark"], needs={"first"})])
    RELEASED.add((wf.id, "first"))
    assert drive(engine, repository, wf.id, timeout=8, idle=1.5).status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"second": 1}
    first = by_ref(repository, wf.id)["first"]
    Orchestrator(queue, store=repository).restart(repository.retrieve(wf.id), first.id)
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    statuses = {ref: s.status.name for ref, s in by_ref(repository, wf.id).items()}
    assert statuses == {"first": "SUCCEEDED", "second": "SUCCEEDED"}
    assert done.status == WorkflowStatus.SUCCEEDED, (
        f"the workflow is {done.status.name} after the restarted stage completed"
    )
    assert RUNS == {"second": 1}


def test_an_instance_added_before_the_parent_starts_runs_when_the_parent_completes(
    repository: WorkflowStore, queue: Queue
) -> None:
    assert hasattr(Orchestrator, "add_multi_instance"), "Orchestrator has no add_multi_instance"
    engine = processor(repository, queue)
    parent = held("mi", needs={"gate"})
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [held("gate"), parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    added = Orchestrator(queue, store=repository).add_multi_instance(wf.id, parent.id, {})
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.NOT_STARTED
    assert stages[added.ref_id].status == WorkflowStatus.NOT_STARTED
    RELEASED.add((wf.id, "gate"))
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.RUNNING
    assert stages[added.ref_id].status == WorkflowStatus.NOT_STARTED
    assert RUNS == {}
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "after": 1}


def test_after_a_restart_of_the_parent_an_add_is_refused_because_the_join_has_run(
    repository: WorkflowStore, queue: Queue
) -> None:
    assert hasattr(Orchestrator, "add_multi_instance"), "Orchestrator has no add_multi_instance"
    from stabilize.errors import MultiInstanceRefusedError

    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    orchestrator = Orchestrator(queue, store=repository)
    orchestrator.add_multi_instance(wf.id, parent.id, {})
    RELEASED.add((wf.id, "mi"))
    assert drive(engine, repository, wf.id, timeout=8, idle=1.5).status == WorkflowStatus.SUCCEEDED
    RELEASED.discard((wf.id, "mi"))
    orchestrator.restart(repository.retrieve(wf.id), parent.id)
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.RUNNING
    assert stages[JOIN].status == WorkflowStatus.SUCCEEDED
    with pytest.raises(MultiInstanceRefusedError) as raised:
        orchestrator.add_multi_instance(wf.id, parent.id, {})
    assert raised.value.refusal == "join_started"
    add(queue, wf, parent)
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].context["_mi_dynamic_refused"]["refusal"] == "join_started"
    assert sorted(ref for ref in stages if ref.startswith("mi_instance_")) == ["mi_instance_1"]
    RELEASED.add((wf.id, "mi"))
    assert drive(engine, repository, wf.id, timeout=8, idle=1.5).status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "after": 1}


def _instance(context: dict[str, Any], needs: set[str]) -> StageExecution:
    return StageExecution.create(
        type="work", name="instance", ref_id="mi_instance_1", context=context, requisite_stage_ref_ids=needs
    )


def _upstream(ref: str, status: WorkflowStatus, dynamic: bool | None) -> StageExecution:
    upstream = StageExecution.create(type="holdparent", name=ref, ref_id=ref)
    upstream.status = status
    if dynamic is not None:
        upstream.mi_config = MultiInstanceConfig(allow_dynamic=dynamic, instance_type="work")
    return upstream


MARKED = {"_mi_dynamic": True, "_mi_parent_ref_id": "mi", "_mi_instance_index": 1}


@pytest.mark.parametrize(
    "upstreams",
    [
        [("mi", WorkflowStatus.RUNNING, True)],
        [("mi", WorkflowStatus.RUNNING, True), ("other", WorkflowStatus.SUCCEEDED, None)],
    ],
    ids=["parent-only", "other-upstream-succeeded"],
)
def test_readiness_lets_a_run_time_instance_past_its_running_dynamic_parent(
    upstreams: list[tuple[str, WorkflowStatus, bool | None]],
) -> None:
    needs = {ref for ref, _, _ in upstreams}
    result = evaluate_readiness(_instance(dict(MARKED), needs), [_upstream(*u) for u in upstreams])
    assert result.phase == PredicatePhase.READY, f"the instance waits for its running parent: {result.reason}"


@pytest.mark.parametrize(
    ("context", "upstreams", "phase"),
    [
        (
            {"_mi_parent_ref_id": "mi", "_mi_instance_index": 1},
            [("mi", WorkflowStatus.RUNNING, True)],
            PredicatePhase.NOT_READY,
        ),
        (MARKED, [("mi", WorkflowStatus.RUNNING, False)], PredicatePhase.NOT_READY),
        (MARKED, [("mi", WorkflowStatus.RUNNING, None)], PredicatePhase.NOT_READY),
        (MARKED, [("mi", WorkflowStatus.NOT_STARTED, True)], PredicatePhase.NOT_READY),
        (MARKED, [("mi", WorkflowStatus.PAUSED, True)], PredicatePhase.NOT_READY),
        (MARKED, [("mi", WorkflowStatus.TERMINAL, True)], PredicatePhase.SKIP),
        (MARKED, [("mi", WorkflowStatus.CANCELED, True)], PredicatePhase.SKIP),
        (MARKED, [("mi", WorkflowStatus.SUCCEEDED, True)], PredicatePhase.READY),
        (
            MARKED,
            [("mi", WorkflowStatus.RUNNING, True), ("other", WorkflowStatus.RUNNING, True)],
            PredicatePhase.NOT_READY,
        ),
        (
            MARKED,
            [("mi", WorkflowStatus.RUNNING, True), ("other", WorkflowStatus.TERMINAL, None)],
            PredicatePhase.SKIP,
        ),
        (
            {**MARKED, "_mi_parent_ref_id": "elsewhere"},
            [("mi", WorkflowStatus.RUNNING, True)],
            PredicatePhase.NOT_READY,
        ),
    ],
    ids=[
        "no-marker",
        "parent-not-dynamic",
        "parent-not-multi-instance",
        "parent-not-started",
        "parent-paused",
        "parent-terminal",
        "parent-canceled",
        "parent-succeeded",
        "other-upstream-running",
        "other-upstream-terminal",
        "marker-names-another-parent",
    ],
)
def test_readiness_keeps_every_other_edge_and_every_other_parent_state(
    context: dict[str, Any], upstreams: list[tuple[str, WorkflowStatus, bool | None]], phase: PredicatePhase
) -> None:
    needs = {ref for ref, _, _ in upstreams}
    result = evaluate_readiness(_instance(dict(context), needs), [_upstream(*u) for u in upstreams])
    assert result.phase == phase, result.reason
