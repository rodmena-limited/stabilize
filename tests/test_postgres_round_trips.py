from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from stabilize import (
    Orchestrator,
    QueueProcessor,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
)
from stabilize.models.status import WorkflowStatus as S
from stabilize.persistence.pool_options import PoolOptions
from stabilize.queue.messages import CompleteWorkflow
from tests.mg_support import scratch_database, stabilize
from tests.wire import Wire

pytest.importorskip("psycopg")

SWITCH = "STABILIZE_PG_PIPELINE"
ONE_BY_ONE_STAGE_LOAD = 6
ONE_BY_ONE_WORKFLOW_LOAD = 5
ONE_BY_ONE_CLAIM = 3
PER_MESSAGE_IN_TENANCY_MODE = 11
PER_STAGE_SINGLE_TENANT = 52
ONE_BY_ONE_PER_STAGE = 90


@pytest.fixture(autouse=True)
def framed_at_any_distance(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(SWITCH, "1")


class Noop(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success()


def _stage(ref: str, needs: set[str]) -> StageExecution:
    return StageExecution(
        ref_id=ref,
        type="probe",
        name=ref,
        context={"n": ref},
        outputs={f"from_{ref}": ref},
        requisite_stage_ref_ids=needs,
        tasks=[
            TaskExecution.create(f"{ref}-1", "noop", stage_start=True),
            TaskExecution.create(f"{ref}-2", "noop", stage_end=True),
        ],
    )


def _chain(length: int) -> Workflow:
    return Workflow.create(
        application="round-trips",
        name="chain",
        stages=[
            StageExecution(
                ref_id=f"s{index}",
                type="noop",
                name=f"s{index}",
                requisite_stage_ref_ids=set() if index == 0 else {f"s{index - 1}"},
                tasks=[TaskExecution.create("t", "noop", stage_start=True, stage_end=True)],
            )
            for index in range(length)
        ],
    )


class Traced:
    def __init__(self, url: str, directory: Path, tenant: str = "") -> None:
        from stabilize.persistence.postgres import PostgresWorkflowStore
        from stabilize.queue.postgres import PostgresQueue

        self.wire = Wire(directory / f"wire-{tenant or 'single'}.log")
        options = PoolOptions(on_borrow=self.wire.on_borrow)
        self.store = PostgresWorkflowStore(url, options=options, tenant=tenant)
        self.queue = PostgresQueue(url, options=options, tenant=tenant)
        registry = TaskRegistry()
        registry.register("noop", Noop)
        self.processor = QueueProcessor(self.queue, store=self.store, task_registry=registry)

    def trips(self, action: Any) -> tuple[Any, list[str]]:
        self.wire.cut()
        result = action()
        return result, self.wire.cut()

    def warmed(self, action: Any) -> tuple[Any, list[str]]:
        action()
        return self.trips(action)

    def run(self, workflow: Workflow) -> tuple[int, list[str]]:
        self.store.store(workflow)
        Orchestrator(self.queue, store=self.store).start(workflow)
        handled, trips = self.trips(lambda: self.processor.process_all(timeout=60.0))
        assert self.store.retrieve(workflow.id).status.name == "SUCCEEDED"
        return handled, trips

    def close(self) -> None:
        self.queue.close()
        self.store.close()
        self.wire.close()


@pytest.fixture()
def single(postgres_container: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Traced]:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    with scratch_database(postgres_container, "trips") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        traced = Traced(url, tmp_path)
        try:
            yield traced
        finally:
            traced.close()


@pytest.fixture()
def tenancy(postgres_container: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Traced]:
    monkeypatch.setenv("STABILIZE_CIRCUIT_BREAKER_ENABLED", "false")
    with scratch_database(postgres_container, "tripst") as url:
        assert stabilize("mg-up", "--db-url", url).returncode == 0
        assert stabilize("mg-tenancy", "enable", "--db-url", url).returncode == 0
        traced = Traced(url, tmp_path, tenant="acme")
        try:
            yield traced
        finally:
            traced.close()


def _three(traced: Traced) -> tuple[Workflow, StageExecution]:
    workflow = Workflow.create(
        application="round-trips",
        name="load",
        stages=[_stage("a", set()), _stage("b", set()), _stage("c", {"a", "b"})],
    )
    traced.store.store(workflow)
    return workflow, next(found for found in workflow.stages if found.ref_id == "c")


def _two_queued(traced: Traced) -> None:
    for _ in range(2):
        workflow = _chain(1)
        traced.store.store(workflow)
        Orchestrator(traced.queue, store=traced.store).start(workflow)
    assert traced.queue.poll_one() is not None


def _shape(stage: Any) -> dict[str, Any]:
    return {
        "ref": stage.ref_id,
        "context": dict(stage.context),
        "tasks": [(task.id, task.name) for task in stage.tasks],
        "workflow": stage.execution.id,
        "known": sorted((found.ref_id, len(found.tasks)) for found in stage.execution.stages),
    }


@pytest.mark.parametrize("mode", ["single", "tenancy"])
def test_loading_a_stage_is_one_round_trip(mode: str, request: pytest.FixtureRequest) -> None:
    traced: Traced = request.getfixturevalue(mode)
    workflow, target = _three(traced)
    stage, trips = traced.warmed(lambda: traced.store.retrieve_stage(target.id))
    assert trips, "the wire trace recorded nothing, so it cannot count"
    assert len(trips) == 1, f"loading one stage took {len(trips)} round trips: {trips}"
    assert _shape(stage) == {
        "ref": "c",
        "context": {"n": "c"},
        "tasks": [(task.id, task.name) for task in target.tasks],
        "workflow": workflow.id,
        "known": [("a", 0), ("b", 0), ("c", 2)],
    }


@pytest.mark.parametrize("mode", ["single", "tenancy"])
def test_loading_a_workflow_is_one_round_trip(mode: str, request: pytest.FixtureRequest) -> None:
    traced: Traced = request.getfixturevalue(mode)
    workflow, _ = _three(traced)
    loaded, trips = traced.warmed(lambda: traced.store.retrieve(workflow.id))
    assert trips, "the wire trace recorded nothing, so it cannot count"
    assert len(trips) == 1, f"loading one workflow took {len(trips)} round trips: {trips}"
    assert sorted((found.ref_id, [task.name for task in found.tasks]) for found in loaded.stages) == sorted(
        (found.ref_id, [task.name for task in found.tasks]) for found in workflow.stages
    )


def test_with_the_switch_off_the_loads_take_a_round_trip_per_statement(
    single: Traced, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, target = _three(single)
    batched = single.store.retrieve_stage(target.id)
    monkeypatch.setenv(SWITCH, "0")
    plain, trips = single.warmed(lambda: single.store.retrieve_stage(target.id))
    assert len(trips) == ONE_BY_ONE_STAGE_LOAD, f"with the switch off, loading one stage took {len(trips)}: {trips}"
    assert _shape(plain) == _shape(batched)
    _, trips = single.warmed(lambda: single.store.retrieve(workflow.id))
    assert len(trips) == ONE_BY_ONE_WORKFLOW_LOAD, f"with the switch off, loading one workflow took {len(trips)}"


def test_a_stage_that_does_not_exist_is_reported_as_not_found(single: Traced) -> None:
    with pytest.raises(ValueError, match="not found"):
        single.store.retrieve_stage("01ZZZZZZZZZZZZZZZZZZZZZZZZ")
    from stabilize.persistence.store import WorkflowNotFoundError

    with pytest.raises(WorkflowNotFoundError):
        single.store.retrieve("01ZZZZZZZZZZZZZZZZZZZZZZZZ")


def _refs(stages: list[Any]) -> list[tuple[str, int]]:
    return sorted((found.ref_id, len(found.tasks)) for found in stages)


AROUND: dict[str, tuple[Any, Any, int]] = {
    "upstream": (lambda store, flow, _: _refs(store.get_upstream_stages(flow.id, "c")), [("a", 2), ("b", 2)], 2),
    "no-upstream": (lambda store, flow, _: _refs(store.get_upstream_stages(flow.id, "a")), [], 1),
    "downstream": (lambda store, flow, _: _refs(store.get_downstream_stages(flow.id, "a")), [("c", 2)], 2),
    "no-downstream": (lambda store, flow, _: _refs(store.get_downstream_stages(flow.id, "c")), [], 1),
    "no-synthetic": (lambda store, flow, target: _refs(store.get_synthetic_stages(flow.id, target.id)), [], 1),
    "ancestor-outputs": (
        lambda store, flow, _: store.get_merged_ancestor_outputs(flow.id, "c"),
        {"from_a": "a", "from_b": "b"},
        1,
    ),
}


@pytest.mark.parametrize("read", list(AROUND))
def test_reading_the_stages_around_a_stage_is_one_round_trip_a_step(single: Traced, read: str) -> None:
    action, wanted, budget = AROUND[read]
    workflow, target = _three(single)
    found, trips = single.warmed(lambda: action(single.store, workflow, target))
    assert found == wanted
    assert trips, "the wire trace recorded nothing, so it cannot count"
    assert len(trips) == budget, f"the {read} read took {len(trips)} round trips, not {budget}: {trips}"


def test_a_transaction_of_one_statement_is_two_round_trips(single: Traced) -> None:
    _two_queued(single)
    message, trips = single.trips(single.queue.poll_one)
    assert message is not None
    assert len(trips) == 2, f"claiming one message took {len(trips)} round trips: {trips}"


def test_with_the_switch_off_a_transaction_of_one_statement_is_three_round_trips(
    single: Traced, monkeypatch: pytest.MonkeyPatch
) -> None:
    _two_queued(single)
    monkeypatch.setenv(SWITCH, "0")
    message, trips = single.trips(single.queue.poll_one)
    assert message is not None
    assert len(trips) == ONE_BY_ONE_CLAIM, f"with the switch off, claiming one message took {len(trips)}: {trips}"


def test_a_one_stage_workflow_in_tenancy_mode_stays_within_eleven_round_trips_a_message(tenancy: Traced) -> None:
    tenancy.run(_chain(1))
    handled, trips = tenancy.run(_chain(1))
    assert handled == 7, f"a one-stage workflow was {handled} messages"
    assert len(trips) <= PER_MESSAGE_IN_TENANCY_MODE * handled, (
        f"a one-stage workflow in tenancy mode took {len(trips)} round trips for {handled} messages, "
        f"{len(trips) / handled:.1f} a message"
    )


def _per_stage(traced: Traced) -> float:
    traced.run(_chain(2))
    _, short = traced.run(_chain(2))
    _, long = traced.run(_chain(6))
    return (len(long) - len(short)) / 4


def test_one_more_stage_in_a_chain_costs_at_most_52_round_trips(single: Traced) -> None:
    per_stage = _per_stage(single)
    assert per_stage <= PER_STAGE_SINGLE_TENANT, f"one more stage in a chain cost {per_stage:.1f} round trips"


def test_with_the_switch_off_one_more_stage_costs_what_it_did_in_0_39_0(
    single: Traced, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(SWITCH, "0")
    per_stage = _per_stage(single)
    assert per_stage >= ONE_BY_ONE_PER_STAGE, f"with the switch off, one more stage cost {per_stage:.1f} round trips"


def _flat(traced: Traced, workflow_status: S, statuses: list[S]) -> Workflow:
    workflow = Workflow.create(
        application="round-trips",
        name="flat",
        stages=[
            StageExecution(
                ref_id=f"s{index}",
                type="noop",
                name=f"s{index}",
                status=status,
                tasks=[TaskExecution.create("t", "noop", stage_start=True, stage_end=True)],
            )
            for index, status in enumerate(statuses)
        ],
    )
    workflow.status = workflow_status
    workflow.start_time = None if workflow_status == S.NOT_STARTED else 1
    traced.store.store(workflow)
    return workflow


def _start(traced: Traced, stages: int) -> tuple[Workflow, S]:
    workflow = _flat(traced, S.NOT_STARTED, [S.NOT_STARTED] * stages)
    Orchestrator(traced.queue, store=traced.store).start(workflow)
    traced.processor.process_one()
    return workflow, S.RUNNING


def _complete(traced: Traced, workflow: Workflow) -> None:
    traced.queue.push(CompleteWorkflow(execution_type=workflow.type.value, execution_id=workflow.id))
    traced.processor.process_one()


def _fail(traced: Traced, stages: int) -> tuple[Workflow, S]:
    workflow = _flat(traced, S.RUNNING, [S.TERMINAL] + [S.RUNNING] * stages)
    _complete(traced, workflow)
    return workflow, S.TERMINAL


def _cancel(traced: Traced, stages: int) -> tuple[Workflow, S]:
    workflow = _flat(traced, S.RUNNING, [S.CANCELED] + [S.NOT_STARTED] * stages)
    traced.store.cancel(workflow.id, "ada", "test")
    _complete(traced, workflow)
    return workflow, S.CANCELED


def _unpause(traced: Traced, stages: int) -> tuple[Workflow, S]:
    workflow = _flat(traced, S.RUNNING, [S.PAUSED] * stages)
    traced.store.pause(workflow.id, "ada")
    Orchestrator(traced.queue, store=traced.store).unpause(workflow)
    return workflow, S.RUNNING


CHANGES = {"start": _start, "fail": _fail, "cancel": _cancel, "unpause": _unpause}


def _held_for(traced: Traced, change: str, stages: int, monkeypatch: pytest.MonkeyPatch) -> int:
    import psycopg

    from stabilize.persistence.postgres.transaction import PostgresTransaction

    update, commit = PostgresTransaction.update_workflow_status, psycopg.Connection.commit
    holds: list[int] = []
    held = [False]

    def updated(txn: Any, *args: Any, **kwargs: Any) -> None:
        update(txn, *args, **kwargs)
        traced.wire.cut()
        held[0] = True

    def committed(conn: Any) -> None:
        commit(conn)
        if held[0]:
            holds.append(len(traced.wire.cut()))
            held[0] = False

    with monkeypatch.context() as patch:
        patch.setattr(PostgresTransaction, "update_workflow_status", updated)
        patch.setattr(psycopg.Connection, "commit", committed)
        workflow, expected = CHANGES[change](traced, stages)
    while (left_over := traced.queue.poll_one()) is not None:
        traced.queue.ack(left_over)
    assert traced.store.retrieve(workflow.id).status == expected
    assert len(holds) == 1, f"{len(holds)} transactions updated the workflow row"
    return holds[0]


@pytest.mark.parametrize("change", list(CHANGES))
def test_the_workflow_row_is_held_no_longer_for_more_stages(
    single: Traced, change: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    few = _held_for(single, change, 2, monkeypatch)
    many = _held_for(single, change, 8, monkeypatch)
    assert few >= 1, "the wire trace recorded nothing, so it cannot count"
    assert many <= few + 1, f"{change} held the workflow row for {many} round trips with 8 stages and {few} with 2"
