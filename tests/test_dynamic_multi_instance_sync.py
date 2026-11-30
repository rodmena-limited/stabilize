from __future__ import annotations

import threading
from contextlib import contextmanager
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, TaskExecution, TaskResult
from stabilize.dag.readiness import PredicatePhase, evaluate_readiness
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import AddMultiInstance, get_message_type_name
from stabilize.stages.builder import StageDefinitionBuilder, register_builder
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from stabilize.tasks.interface import RetryableTask, Task
from tests.audit_support import drive, make_processor, stage, start

RUNS: dict[str, int] = {}
RELEASED: set[tuple[str, str]] = set()
JOIN = "mi_mi_join"


class Hold(RetryableTask):
    def get_timeout(self) -> timedelta:
        return timedelta(minutes=5)

    def get_backoff_period(self, stage: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=100)

    def execute(self, stage: StageExecution) -> TaskResult:
        if (stage.execution.id, stage.ref_id) in RELEASED:
            return TaskResult.success()
        return TaskResult.running()


class Mark(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        RUNS[stage.ref_id] = RUNS.get(stage.ref_id, 0) + 1
        return TaskResult.success(outputs={"ran": stage.ref_id})


class Boom(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.terminal("the instance failed")


class WorkStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "work"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("mark", "mark", stage_start=True, stage_end=True)]


class GatedStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "gated"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)]


class BrokenStageBuilder(StageDefinitionBuilder):
    @property
    def type(self) -> str:
        return "broken"

    def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
        return [TaskExecution.create("boom", "boom", stage_start=True, stage_end=True)]


TASKS = {"hold": Hold, "mark": Mark, "boom": Boom}


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    register_builder(WorkStageBuilder())
    register_builder(GatedStageBuilder())
    register_builder(BrokenStageBuilder())
    RUNS.clear()
    RELEASED.clear()


def _held(ref: str, needs: set[str] | None = None) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="holdparent",
        name=ref,
        requisite_stage_ref_ids=set(needs or set()),
        tasks=[TaskExecution.create("hold", "hold", stage_start=True, stage_end=True)],
    )


def _processor(repository: WorkflowStore, queue: Queue) -> Any:
    return make_processor(repository, queue, TASKS, task_backoff_min_delay_ms=100, task_backoff_max_delay_ms=100)


def _by_ref(repository: WorkflowStore, workflow_id: str) -> dict[str, StageExecution]:
    return {s.ref_id: s for s in repository.retrieve(workflow_id).stages}


def _add(queue: Queue, wf: Any, parent: StageExecution, context: dict[str, Any] | None = None) -> None:
    queue.push(
        AddMultiInstance(
            execution_type=wf.type.value,
            execution_id=wf.id,
            stage_id=parent.id,
            instance_context=dict(context or {}),
        )
    )


def test_create_dynamic_returns_a_join_that_requires_the_parent_and_every_initial_instance() -> None:
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    assert [s.ref_id for s in built] == [JOIN], "create_dynamic(initial_count=0) returned no join stage"
    assert built[0].requisite_stage_ref_ids == {"mi"}
    assert built[0].type == "noop"
    seeded_parent = _held("mi")
    seeded = MultiInstanceBuilder.create_dynamic(parent_stage=seeded_parent, instance_type="work", initial_count=2)
    assert [s.ref_id for s in seeded] == ["mi_instance_0", "mi_instance_1", JOIN]
    assert seeded[-1].requisite_stage_ref_ids == {"mi", "mi_instance_0", "mi_instance_1"}
    assert seeded_parent.mi_config is not None and seeded_parent.mi_config.allow_dynamic is True


def test_an_added_instance_runs_while_its_parent_is_running(repository: WorkflowStore, queue: Queue) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    _add(queue, wf, parent, {"item": "first"})
    drive(processor, repository, wf.id, timeout=4, idle=1.0)
    stages = _by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.RUNNING
    assert "mi_instance_1" in stages, "the add created no instance"
    assert stages["mi_instance_1"].status == WorkflowStatus.SUCCEEDED, (
        f"the added instance is {stages['mi_instance_1'].status.name} while its parent is RUNNING"
    )
    assert stages["mi_instance_1"].context.get("item") == "first"
    assert RUNS.get("mi_instance_1") == 1
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS.get("mi_instance_1") == 1, f"the instance ran {RUNS.get('mi_instance_1')} times"


def test_an_instance_built_with_the_workflow_still_waits_for_the_parent(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=1)
    wf = start(repository, queue, [parent, *built])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    stages = _by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.RUNNING
    assert stages["mi_instance_0"].status == WorkflowStatus.NOT_STARTED
    assert RUNS.get("mi_instance_0") is None
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS.get("mi_instance_0") == 1


def test_an_instance_stored_without_the_run_time_marker_waits_for_the_parent(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    parent.mi_config = MultiInstanceConfig(allow_dynamic=True, sync_on_complete=True, instance_type="work")
    parent.context["_mi_instance_count"] = 1
    earlier = StageExecution.create(
        type="work",
        name="mi [instance 1]",
        ref_id="mi_instance_1",
        context={"_mi_parent_ref_id": "mi", "_mi_instance_index": 1},
        requisite_stage_ref_ids={"mi"},
    )
    wf = start(repository, queue, [parent, earlier])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    assert _by_ref(repository, wf.id)["mi_instance_1"].status == WorkflowStatus.NOT_STARTED
    _add(queue, wf, parent)
    drive(processor, repository, wf.id, timeout=4, idle=1.0)
    stages = _by_ref(repository, wf.id)
    assert stages["mi_instance_1"].status == WorkflowStatus.NOT_STARTED
    assert "mi_instance_2" in stages
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "mi_instance_2": 1}


def test_a_stage_after_the_join_waits_for_an_instance_added_at_run_time(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="gated", initial_count=1)
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    _add(queue, wf, parent)
    drive(processor, repository, wf.id, timeout=4, idle=1.0)
    assert "mi_instance_2" in _by_ref(repository, wf.id), "the add created no instance"
    RELEASED.add((wf.id, "mi"))
    RELEASED.add((wf.id, "mi_instance_0"))
    drive(processor, repository, wf.id, timeout=6, idle=1.5)
    stages = _by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.SUCCEEDED
    assert stages["mi_instance_0"].status == WorkflowStatus.SUCCEEDED
    assert stages["mi_instance_2"].status == WorkflowStatus.RUNNING
    assert stages["after"].status == WorkflowStatus.NOT_STARTED, (
        f"the stage after the join is {stages['after'].status.name} while the added instance is still RUNNING"
    )
    assert RUNS.get("after") is None
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_0", "mi_instance_2"}
    RELEASED.add((wf.id, "mi_instance_2"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS.get("after") == 1
    final = _by_ref(repository, wf.id)
    assert final["after"].start_time is not None and final["mi_instance_2"].end_time is not None
    assert final["after"].start_time >= final["mi_instance_2"].end_time


def test_with_no_instance_added_the_join_and_what_follows_run_when_the_parent_completes(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    assert JOIN in {s.ref_id for s in built}, "create_dynamic(initial_count=0) returned no join stage"
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    assert _by_ref(repository, wf.id)["after"].status == WorkflowStatus.NOT_STARTED
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"after": 1}


def test_a_failed_added_instance_fails_the_workflow_and_what_follows_never_runs(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="broken", initial_count=0)
    assert JOIN in {s.ref_id for s in built}, "create_dynamic(initial_count=0) returned no join stage"
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    _add(queue, wf, parent)
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.TERMINAL
    stages = _by_ref(repository, wf.id)
    assert stages["mi_instance_1"].status == WorkflowStatus.TERMINAL
    assert stages["after"].status not in (WorkflowStatus.RUNNING, WorkflowStatus.SUCCEEDED)
    assert RUNS.get("after") is None


def test_an_add_that_arrives_after_the_parent_completed_is_refused_and_recorded(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built, _held("side")])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    RELEASED.add((wf.id, "mi"))
    drive(processor, repository, wf.id, timeout=4, idle=1.0)
    assert _by_ref(repository, wf.id)["mi"].status == WorkflowStatus.SUCCEEDED
    assert repository.retrieve(wf.id).status == WorkflowStatus.RUNNING
    dead_letters_before = queue.dlq_size()
    seen: list[str] = []

    def spy(msg: Any) -> bool:
        if get_message_type_name(msg) == "AddMultiInstance" and msg.message_id:
            seen.append(msg.message_id)
        return False

    _add(queue, wf, parent, {"item": "late"})
    drive(processor, repository, wf.id, timeout=4, idle=1.0, drop=spy)
    stages = _by_ref(repository, wf.id)
    assert [ref for ref in stages if ref.startswith("mi_instance_")] == []
    refused = stages["mi"].context.get("_mi_dynamic_refused")
    assert refused is not None, "the late add left no record on the parent"
    assert refused["refusal"] == "parent_complete"
    assert refused["instance_type"] == "work"
    assert queue.dlq_size() == dead_letters_before
    assert len(seen) == 1, f"the refused add was delivered {len(seen)} times"
    assert repository.is_message_processed(seen[0]), "the refused add was not marked processed"
    RELEASED.add((wf.id, "side"))
    assert drive(processor, repository, wf.id, timeout=8, idle=1.5).status == WorkflowStatus.SUCCEEDED


def test_the_synchronous_add_has_stored_the_instance_when_it_returns(repository: WorkflowStore, queue: Queue) -> None:
    assert hasattr(Orchestrator, "add_multi_instance"), "Orchestrator has no add_multi_instance"
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    orchestrator = Orchestrator(queue, store=repository)
    added = orchestrator.add_multi_instance(wf.id, parent.id, {"item": "sync"})
    assert added.ref_id == "mi_instance_1"
    stages = _by_ref(repository, wf.id)
    assert stages["mi_instance_1"].id == added.id
    assert stages["mi_instance_1"].type == "work"
    assert stages["mi_instance_1"].context.get("item") == "sync"
    assert stages["mi_instance_1"].status == WorkflowStatus.NOT_STARTED
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_1"}
    assert stages["mi"].context.get("_mi_instance_count") == 1
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "after": 1}


def test_the_synchronous_add_raises_for_each_refusal_and_stores_nothing(
    repository: WorkflowStore, queue: Queue
) -> None:
    from stabilize.errors import MultiInstanceRefusedError

    processor = _processor(repository, queue)
    dynamic = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=dynamic, instance_type="work", initial_count=0)
    fixed = _held("fixed")
    fixed_built = MultiInstanceBuilder.create_fixed(parent_stage=fixed, count=1, instance_type="work")
    vanished = _held("vanished")
    vanished.mi_config = MultiInstanceConfig(allow_dynamic=True, sync_on_complete=True, instance_type="gone_type")
    plain = _held("plain")
    wf = start(repository, queue, [dynamic, *built, fixed, *fixed_built, vanished, plain])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    RELEASED.add((wf.id, "mi"))
    drive(processor, repository, wf.id, timeout=4, idle=1.0)
    assert _by_ref(repository, wf.id)["mi"].status == WorkflowStatus.SUCCEEDED
    orchestrator = Orchestrator(queue, store=repository)
    before = sorted(_by_ref(repository, wf.id))
    queued_before = queue.size()
    expected = {
        "plain": "not_multi_instance",
        "fixed": "not_dynamic",
        "vanished": "no_builder",
        "mi": "parent_complete",
    }
    for ref, refusal in expected.items():
        target = _by_ref(repository, wf.id)[ref]
        with pytest.raises(MultiInstanceRefusedError) as raised:
            orchestrator.add_multi_instance(wf.id, target.id, {})
        assert raised.value.refusal == refusal, f"{ref}: refused as {raised.value.refusal}"
        assert raised.value.stage_id == target.id
    assert sorted(_by_ref(repository, wf.id)) == before
    assert queue.size() == queued_before
    for ref in expected:
        assert _by_ref(repository, wf.id)[ref].context.get("_mi_dynamic_refused") is None


def test_twelve_adds_from_four_threads_make_twelve_instances_the_join_requires(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    assert hasattr(Orchestrator, "add_multi_instance"), "Orchestrator has no add_multi_instance"
    processor = _processor(file_repository, file_queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(file_repository, file_queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(processor, file_repository, wf.id, timeout=2, idle=0.5)
    orchestrator = Orchestrator(file_queue, store=file_repository)
    errors: list[BaseException] = []

    def worker(base: int) -> None:
        try:
            for n in range(3):
                orchestrator.add_multi_instance(wf.id, parent.id, {"item": base * 10 + n})
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert errors == []
    stages = _by_ref(file_repository, wf.id)
    refs = sorted(ref for ref in stages if ref.startswith("mi_instance_"))
    assert len(refs) == 12, f"12 adds stored {len(refs)} instances: {refs}"
    assert stages["mi"].context.get("_mi_instance_count") == 12
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", *refs}
    assert sorted(stages[ref].context["item"] for ref in refs) == sorted(i * 10 + n for i in range(4) for n in range(3))
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, file_repository, wf.id, timeout=30, idle=2.0)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {**dict.fromkeys(refs, 1), "after": 1}


def test_an_add_interrupted_after_its_commit_leaves_one_instance_the_join_requires_once(
    repository: WorkflowStore, queue: Queue
) -> None:
    processor = _processor(repository, queue)
    parent = _held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    assert JOIN in {s.ref_id for s in built}, "create_dynamic(initial_count=0) returned no join stage"
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(processor, repository, wf.id, timeout=2, idle=0.5)
    original = repository.transaction
    state = {"armed": False, "raised": False}

    @contextmanager
    def transaction(*args: Any, **kwargs: Any) -> Any:
        with original(*args, **kwargs) as txn:
            yield txn
        if state["armed"] and not state["raised"]:
            state["raised"] = True
            raise ConnectionError("server closed the connection unexpectedly")

    repository.transaction = transaction  # type: ignore[method-assign]
    handler = processor._handlers[AddMultiInstance]
    handle = handler.handle

    def armed_handle(message: Any) -> None:
        state["armed"] = True
        try:
            handle(message)
        finally:
            state["armed"] = False

    handler.handle = armed_handle  # type: ignore[method-assign]
    _add(queue, wf, parent)
    drive(processor, repository, wf.id, timeout=6, idle=2.0)
    assert state["raised"], "the interruption after the commit never fired"
    stages = _by_ref(repository, wf.id)
    assert [ref for ref in stages if ref.startswith("mi_instance_")] == ["mi_instance_1"]
    assert stages["mi"].context.get("_mi_instance_count") == 1
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_1"}
    RELEASED.add((wf.id, "mi"))
    done = drive(processor, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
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
