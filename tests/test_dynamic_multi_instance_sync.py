from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue
from stabilize.queue.messages import AddMultiInstance, get_message_type_name
from stabilize.stages.multi_instance_builder import MultiInstanceBuilder
from tests.audit_support import drive, stage, start
from tests.dynamic_instance_support import JOIN, RELEASED, RUNS, add, by_ref, held, processor, reset


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    reset()


def test_create_dynamic_returns_a_join_that_requires_the_parent_and_every_initial_instance() -> None:
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    assert [s.ref_id for s in built] == [JOIN], "create_dynamic(initial_count=0) returned no join stage"
    assert built[0].requisite_stage_ref_ids == {"mi"}
    assert built[0].type == "noop"
    seeded_parent = held("mi")
    seeded = MultiInstanceBuilder.create_dynamic(parent_stage=seeded_parent, instance_type="work", initial_count=2)
    assert [s.ref_id for s in seeded] == ["mi_instance_0", "mi_instance_1", JOIN]
    assert seeded[-1].requisite_stage_ref_ids == {"mi", "mi_instance_0", "mi_instance_1"}
    assert seeded_parent.mi_config is not None and seeded_parent.mi_config.allow_dynamic is True


def test_an_added_instance_runs_while_its_parent_is_running(repository: WorkflowStore, queue: Queue) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    add(queue, wf, parent, {"item": "first"})
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.RUNNING
    assert "mi_instance_1" in stages, "the add created no instance"
    assert stages["mi_instance_1"].status == WorkflowStatus.SUCCEEDED, (
        f"the added instance is {stages['mi_instance_1'].status.name} while its parent is RUNNING"
    )
    assert stages["mi_instance_1"].context.get("item") == "first"
    assert RUNS.get("mi_instance_1") == 1
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS.get("mi_instance_1") == 1, f"the instance ran {RUNS.get('mi_instance_1')} times"


def test_an_instance_built_with_the_workflow_still_waits_for_the_parent(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=1)
    wf = start(repository, queue, [parent, *built])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.RUNNING
    assert stages["mi_instance_0"].status == WorkflowStatus.NOT_STARTED
    assert RUNS.get("mi_instance_0") is None
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS.get("mi_instance_0") == 1


def test_an_instance_stored_without_the_run_time_marker_waits_for_the_parent(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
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
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    assert by_ref(repository, wf.id)["mi_instance_1"].status == WorkflowStatus.NOT_STARTED
    add(queue, wf, parent)
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    stages = by_ref(repository, wf.id)
    assert stages["mi_instance_1"].status == WorkflowStatus.NOT_STARTED
    assert "mi_instance_2" in stages
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "mi_instance_2": 1}


def test_a_stage_after_the_join_waits_for_an_instance_added_at_run_time(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="gated", initial_count=1)
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    add(queue, wf, parent)
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    assert "mi_instance_2" in by_ref(repository, wf.id), "the add created no instance"
    RELEASED.add((wf.id, "mi"))
    RELEASED.add((wf.id, "mi_instance_0"))
    drive(engine, repository, wf.id, timeout=6, idle=1.5)
    stages = by_ref(repository, wf.id)
    assert stages["mi"].status == WorkflowStatus.SUCCEEDED
    assert stages["mi_instance_0"].status == WorkflowStatus.SUCCEEDED
    assert stages["mi_instance_2"].status == WorkflowStatus.RUNNING
    assert stages["after"].status == WorkflowStatus.NOT_STARTED, (
        f"the stage after the join is {stages['after'].status.name} while the added instance is still RUNNING"
    )
    assert RUNS.get("after") is None
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_0", "mi_instance_2"}
    RELEASED.add((wf.id, "mi_instance_2"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS.get("after") == 1
    final = by_ref(repository, wf.id)
    assert final["after"].start_time is not None and final["mi_instance_2"].end_time is not None
    assert final["after"].start_time >= final["mi_instance_2"].end_time


def test_with_no_instance_added_the_join_and_what_follows_run_when_the_parent_completes(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    assert JOIN in {s.ref_id for s in built}, "create_dynamic(initial_count=0) returned no join stage"
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    assert by_ref(repository, wf.id)["after"].status == WorkflowStatus.NOT_STARTED
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"after": 1}


def test_a_failed_added_instance_fails_the_workflow_and_what_follows_never_runs(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="broken", initial_count=0)
    assert JOIN in {s.ref_id for s in built}, "create_dynamic(initial_count=0) returned no join stage"
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    add(queue, wf, parent)
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.TERMINAL
    stages = by_ref(repository, wf.id)
    assert stages["mi_instance_1"].status == WorkflowStatus.TERMINAL
    assert stages["after"].status not in (WorkflowStatus.RUNNING, WorkflowStatus.SUCCEEDED)
    assert RUNS.get("after") is None


def test_an_add_that_arrives_after_the_parent_completed_is_refused_and_recorded(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built, held("side")])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    RELEASED.add((wf.id, "mi"))
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    assert by_ref(repository, wf.id)["mi"].status == WorkflowStatus.SUCCEEDED
    assert repository.retrieve(wf.id).status == WorkflowStatus.RUNNING
    dead_letters_before = queue.dlq_size()
    seen: list[str] = []

    def spy(msg: Any) -> bool:
        if get_message_type_name(msg) == "AddMultiInstance" and msg.message_id:
            seen.append(msg.message_id)
        return False

    add(queue, wf, parent, {"item": "late"})
    drive(engine, repository, wf.id, timeout=4, idle=1.0, drop=spy)
    stages = by_ref(repository, wf.id)
    assert [ref for ref in stages if ref.startswith("mi_instance_")] == []
    refused = stages["mi"].context.get("_mi_dynamic_refused")
    assert refused is not None, "the late add left no record on the parent"
    assert refused["refusal"] == "parent_complete"
    assert refused["instance_type"] == "work"
    assert queue.dlq_size() == dead_letters_before
    assert len(seen) == 1, f"the refused add was delivered {len(seen)} times"
    assert repository.is_message_processed(seen[0]), "the refused add was not marked processed"
    RELEASED.add((wf.id, "side"))
    assert drive(engine, repository, wf.id, timeout=8, idle=1.5).status == WorkflowStatus.SUCCEEDED


def test_the_synchronous_add_has_stored_the_instance_when_it_returns(repository: WorkflowStore, queue: Queue) -> None:
    assert hasattr(Orchestrator, "add_multi_instance"), "Orchestrator has no add_multi_instance"
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    orchestrator = Orchestrator(queue, store=repository)
    added = orchestrator.add_multi_instance(wf.id, parent.id, {"item": "sync"})
    assert added.ref_id == "mi_instance_1"
    stages = by_ref(repository, wf.id)
    assert stages["mi_instance_1"].id == added.id
    assert stages["mi_instance_1"].type == "work"
    assert stages["mi_instance_1"].context.get("item") == "sync"
    assert stages["mi_instance_1"].status == WorkflowStatus.NOT_STARTED
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_1"}
    assert stages["mi"].context.get("_mi_instance_count") == 1
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "after": 1}


def test_the_synchronous_add_raises_for_each_refusal_and_stores_nothing(
    repository: WorkflowStore, queue: Queue
) -> None:
    from stabilize.errors import MultiInstanceRefusedError

    engine = processor(repository, queue)
    dynamic = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=dynamic, instance_type="work", initial_count=0)
    fixed = held("fixed")
    fixed_built = MultiInstanceBuilder.create_fixed(parent_stage=fixed, count=1, instance_type="work")
    vanished = held("vanished")
    vanished.mi_config = MultiInstanceConfig(allow_dynamic=True, sync_on_complete=True, instance_type="gone_type")
    plain = held("plain")
    wf = start(repository, queue, [dynamic, *built, fixed, *fixed_built, vanished, plain])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
    RELEASED.add((wf.id, "mi"))
    drive(engine, repository, wf.id, timeout=4, idle=1.0)
    assert by_ref(repository, wf.id)["mi"].status == WorkflowStatus.SUCCEEDED
    orchestrator = Orchestrator(queue, store=repository)
    before = sorted(by_ref(repository, wf.id))
    queued_before = queue.size()
    expected = {
        "plain": "not_multi_instance",
        "fixed": "not_dynamic",
        "vanished": "no_builder",
        "mi": "parent_complete",
    }
    for ref, refusal in expected.items():
        target = by_ref(repository, wf.id)[ref]
        with pytest.raises(MultiInstanceRefusedError) as raised:
            orchestrator.add_multi_instance(wf.id, target.id, {})
        assert raised.value.refusal == refusal, f"{ref}: refused as {raised.value.refusal}"
        assert raised.value.stage_id == target.id
    assert sorted(by_ref(repository, wf.id)) == before
    assert queue.size() == queued_before
    for ref in expected:
        assert by_ref(repository, wf.id)[ref].context.get("_mi_dynamic_refused") is None


def test_twelve_adds_from_four_threads_make_twelve_instances_the_join_requires(
    file_repository: WorkflowStore, file_queue: Queue
) -> None:
    assert hasattr(Orchestrator, "add_multi_instance"), "Orchestrator has no add_multi_instance"
    engine = processor(file_repository, file_queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    wf = start(file_repository, file_queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, file_repository, wf.id, timeout=2, idle=0.5)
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
    stages = by_ref(file_repository, wf.id)
    refs = sorted(ref for ref in stages if ref.startswith("mi_instance_"))
    assert len(refs) == 12, f"12 adds stored {len(refs)} instances: {refs}"
    assert stages["mi"].context.get("_mi_instance_count") == 12
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", *refs}
    assert sorted(stages[ref].context["item"] for ref in refs) == sorted(i * 10 + n for i in range(4) for n in range(3))
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, file_repository, wf.id, timeout=30, idle=2.0)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {**dict.fromkeys(refs, 1), "after": 1}


def test_an_add_interrupted_after_its_commit_leaves_one_instance_the_join_requires_once(
    repository: WorkflowStore, queue: Queue
) -> None:
    engine = processor(repository, queue)
    parent = held("mi")
    built = MultiInstanceBuilder.create_dynamic(parent_stage=parent, instance_type="work", initial_count=0)
    assert JOIN in {s.ref_id for s in built}, "create_dynamic(initial_count=0) returned no join stage"
    wf = start(repository, queue, [parent, *built, stage("after", ["mark"], needs={JOIN})])
    drive(engine, repository, wf.id, timeout=2, idle=0.5)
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
    handler = engine._handlers[AddMultiInstance]
    handle = handler.handle

    def armed_handle(message: Any) -> None:
        state["armed"] = True
        try:
            handle(message)
        finally:
            state["armed"] = False

    handler.handle = armed_handle  # type: ignore[method-assign]
    add(queue, wf, parent)
    drive(engine, repository, wf.id, timeout=6, idle=2.0)
    assert state["raised"], "the interruption after the commit never fired"
    stages = by_ref(repository, wf.id)
    assert [ref for ref in stages if ref.startswith("mi_instance_")] == ["mi_instance_1"]
    assert stages["mi"].context.get("_mi_instance_count") == 1
    assert stages[JOIN].requisite_stage_ref_ids == {"mi", "mi_instance_1"}
    RELEASED.add((wf.id, "mi"))
    done = drive(engine, repository, wf.id, timeout=8, idle=1.5)
    assert done.status == WorkflowStatus.SUCCEEDED
    assert RUNS == {"mi_instance_1": 1, "after": 1}
