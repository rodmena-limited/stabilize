from __future__ import annotations

import itertools
import threading
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest

from stabilize import Orchestrator, StageExecution, Task, TaskResult, Workflow
from stabilize.handlers.complete_workflow import CompleteWorkflowHandler
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import CancelStage, StartStage
from stabilize.recovery_rules import can_start
from stabilize.tasks.interface import RetryableTask
from tests.flow_engine import Engine, by_ref, show, stage


@pytest.mark.parametrize("dead", ["none", "a", "b", "c"])
def test_multi_merge_fires_once_per_live_branch(repository: Any, queue: Any, dead: str) -> None:
    triggers: list[Any] = []

    class Merge(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            triggers.append(s.context.get("_mm_trigger"))
            return TaskResult.success()

    eng = Engine(repository, queue, {"merge": Merge()})
    names = ["a", "b", "c"]
    wf = eng.run(
        [
            stage("root", "mark", split_type=SplitType.OR, split_conditions={n: str(n != dead) for n in names}),
            *[stage(n, "mark", {"root"}) for n in names],
            stage("mm", "merge", set(names), join_type=JoinType.MULTI_MERGE),
            stage("after", "mark", {"mm"}),
        ]
    )
    live = [n for n in names if n != dead]
    assert sorted(triggers) == live, f"{triggers} {show(wf, eng)}"
    assert wf.status == S.SUCCEEDED, show(wf, eng)


@pytest.mark.parametrize("gate_first", [True, False])
def test_a_gated_stage_runs_only_while_the_milestone_is_in_its_status(
    file_repository: Any, file_queue: Any, gate_first: bool
) -> None:
    repository, queue = file_repository, file_queue
    seen: list[str] = []

    class Gated(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            seen.append(by_ref(repository.retrieve(s.execution.id), "ticket").status.name)
            return TaskResult.success()

    eng = Engine(repository, queue, {"gated": Gated()})
    gated = stage("gated", "gated", {"root"}, milestone_ref_id="ticket", milestone_status="RUNNING")
    chain = [stage("pre", "mark", {"root"}), stage("ticket", ["mark", "mark", "mark"], {"pre"})]
    body = [gated, *chain] if gate_first else [*chain, gated]
    wf = eng.run([stage("root", "mark"), *body])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert set(seen) <= {"RUNNING"}, f"ran while ticket was {seen}: {show(wf, eng)}"


@pytest.mark.parametrize("status", ["RUNNING", "running", "NOPE"])
def test_a_milestone_status_name_is_checked_when_the_workflow_is_built(status: str) -> None:
    def build() -> Any:
        return Workflow.create(
            application="r",
            name="x",
            stages=[stage("a", "mark"), stage("g", "mark", milestone_ref_id="a", milestone_status=status)],
        )

    if status == "RUNNING":
        build()
        return
    with pytest.raises(ValueError):
        build()


@pytest.mark.parametrize("ref", ["present", "missing"])
def test_a_milestone_reference_to_a_missing_stage(repository: Any, queue: Any, ref: str) -> None:
    eng = Engine(repository, queue, {})
    gated = stage("g", "mark", {"a"}, milestone_ref_id="a", milestone_status="SUCCEEDED")
    stored = Workflow.create(application="repro", name="repro", stages=[stage("a", "mark"), gated])
    gated.milestone_ref_id = "a" if ref == "present" else "zz"
    repository.store(stored)
    Orchestrator(queue, store=repository).start(stored)
    wf = eng.drive(stored.id)
    assert ("g" in eng.mark.ran) == (ref == "present"), show(wf, eng)


def test_a_disabled_member_does_not_decide_a_deferred_choice(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {})
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("a", "mark", {"root"}, {"stageEnabled": False}, deferred_choice_group="g"),
            stage("b", "mark", {"root"}, deferred_choice_group="g"),
            stage("after", "mark", {"a", "b"}),
        ]
    )
    assert "b" in eng.mark.ran, show(wf, eng)
    assert wf.status == S.SUCCEEDED, show(wf, eng)


def test_a_disabled_member_that_settled_earlier_does_not_decide_the_choice(repository: Any, queue: Any) -> None:
    eng = Engine(repository, queue, {})
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("a", "mark", {"root"}, {"stageEnabled": False}, deferred_choice_group="g"),
            stage("slow", ["mark"] * 5, {"root"}),
            stage("b", "mark", {"slow"}, deferred_choice_group="g"),
        ]
    )
    assert by_ref(wf, "a").status == S.SKIPPED
    assert "b" in eng.mark.ran, show(wf, eng)


@pytest.mark.parametrize("live", [True, False])
def test_a_member_that_started_still_decides_the_choice(repository: Any, queue: Any, live: bool) -> None:
    eng = Engine(repository, queue, {})
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("a", "mark", {"root"}, deferred_choice_group="g" if live else None),
            stage("slow", ["mark"] * 5, {"root"}),
            stage("b", "mark", {"slow"}, deferred_choice_group="g"),
        ]
    )
    assert ("b" in eng.mark.ran) == (not live), show(wf, eng)


@pytest.mark.parametrize("selected", [2, 1])
def test_an_unreachable_n_of_m_threshold_ends_promptly(repository: Any, queue: Any, selected: int) -> None:
    eng = Engine(repository, queue, {}, max_stage_wait_retries=100000)
    names = ["a", "b", "c"]
    chosen = {n: str(i < selected) for i, n in enumerate(names)}
    wf = eng.run(
        [
            stage("root", "mark", split_type=SplitType.OR, split_conditions=chosen),
            *[stage(n, "mark", {"root"}) for n in names],
            stage("join", "mark", set(names), join_type=JoinType.N_OF_M, join_threshold=2),
        ],
        timeout=8.0,
    )
    assert wf.status.is_complete, show(wf, eng)
    assert ("join" in eng.mark.ran) == (selected == 2), show(wf, eng)


@pytest.mark.parametrize("chosen", [False, True], ids=["left_out", "reached"])
def test_a_threshold_join_is_decided_when_a_branch_reaches_it(repository: Any, queue: Any, chosen: bool) -> None:
    calls = itertools.count()

    class Slow(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.running() if next(calls) < 5 else TaskResult.success()

    eng = Engine(repository, queue, {"slow": Slow()}, max_stage_wait_retries=100000)
    first, second = {"slow": "True", "join": "False"}, {"end": "True", "join": str(chosen)}
    wf = eng.run(
        [
            stage("root", "mark", split_type=SplitType.OR, split_conditions=first),
            stage("slow", "slow", {"root"}, split_type=SplitType.OR, split_conditions=second),
            stage("join", "mark", {"root", "slow"}, join_type=JoinType.N_OF_M, join_threshold=2),
            stage("end", "mark", {"slow"}),
        ],
        timeout=8.0,
    )
    assert by_ref(wf, "join").status == (S.TERMINAL if chosen else S.SKIPPED), show(wf, eng)
    assert wf.status == (S.TERMINAL if chosen else S.SUCCEEDED), show(wf, eng)


def test_stage_enabled_reads_an_upstream_output(repository: Any, queue: Any) -> None:
    class Publish(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success(outputs={"deploy": True, "n": 3})

    eng = Engine(repository, queue, {"publish": Publish()})
    enabled = {"stageEnabled": {"type": "expression", "expression": "n > 2"}}
    disabled = {"stageEnabled": {"type": "expression", "expression": "n > 5"}}
    dotted = {"stageEnabled": {"type": "expression", "expression": "src.n > 2"}}
    wf = eng.run(
        [
            stage("src", "publish"),
            stage("on", "mark", {"src"}, enabled),
            stage("off", "mark", {"src"}, disabled),
            stage("dot", "mark", {"src"}, dotted),
        ]
    )
    assert wf.status == S.SUCCEEDED
    assert sorted(eng.mark.ran) == ["dot", "on"], show(wf, eng)


@pytest.mark.parametrize("join", ["DISCRIMINATOR", "OR", "MULTI_MERGE", "AND"])
def test_recovery_uses_the_join_rule(repository: Any, queue: Any, join: str) -> None:
    wf = Workflow.create(
        application="repro",
        name="x",
        stages=[stage("a", "mark"), stage("b", "mark"), stage("j", "mark", {"a", "b"}, join_type=JoinType[join])],
    )
    by_ref(wf, "a").status = S.SUCCEEDED
    by_ref(wf, "b").status = S.RUNNING
    by_ref(wf, "j").context.update({"_activated_branches": ["a"]} if join == "OR" else {})
    assert can_start(by_ref(wf, "j"), wf) == (join != "AND")


def test_a_gated_stage_starts_as_soon_as_the_milestone_is_reached(file_repository: Any, file_queue: Any) -> None:
    seen: list[str] = []

    class Gated(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            seen.append(by_ref(file_repository.retrieve(s.execution.id), "ticket").status.name)
            return TaskResult.success()

    class Ticket(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success() if seen else TaskResult.running()

    registered = {"gated": Gated(), "ticket": Ticket()}
    eng = Engine(file_repository, file_queue, registered, handler_retry_delay_seconds=60)
    wf = eng.run(
        [
            stage("root", "mark"),
            stage("gated", "gated", {"root"}, milestone_ref_id="ticket", milestone_status="RUNNING"),
            stage("pre", ["mark"] * 3, {"root"}),
            stage("ticket", "ticket", {"pre"}),
        ],
        timeout=20,
        idle=8,
    )
    assert seen == ["RUNNING"], f"the gated stage saw the ticket {seen}: {show(wf, eng)}"
    assert wf.status == S.SUCCEEDED, show(wf, eng)


@pytest.mark.parametrize("behind", [False, True])
def test_a_milestone_that_waits_for_its_own_gate_is_refused(behind: bool) -> None:
    def build() -> Workflow:
        gate = stage("gate", "mark", milestone_ref_id="ticket", milestone_status="RUNNING")
        ticket = stage("ticket", "mark", {"mid"} if behind else set())
        return Workflow.create(application="r", name="x", stages=[gate, stage("mid", "mark", {"gate"}), ticket])

    if not behind:
        assert build().stages
        return
    with pytest.raises(ValueError, match="milestone"):
        build()


@pytest.mark.parametrize("cancel", [False, True])
def test_a_cancelled_branch_does_not_stop_a_sibling_between_stages(
    file_repository: Any, file_queue: Any, cancel: bool
) -> None:
    class Hold(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.suspend()

    eng = Engine(file_repository, file_queue, {"hold": Hold()})
    handler = eng.processor._handlers[StartStage]
    original = handler.handle
    entered: list[str] = []

    def cancel_the_other_branch(execution_id: str) -> None:
        held = by_ref(file_repository.retrieve(execution_id), "w")
        file_queue.push(CancelStage(execution_type="PIPELINE", execution_id=execution_id, stage_id=held.id))
        for _ in range(40):
            eng.processor.process_one()
            if by_ref(file_repository.retrieve(execution_id), "w").status == S.CANCELED:
                break
        for _ in range(3):
            eng.processor.process_one()

    def handle(message: Any) -> None:
        if file_repository.retrieve_stage(message.stage_id).ref_id == "b2" and not entered:
            entered.append("b2")
            if cancel:
                worker = threading.Thread(target=cancel_the_other_branch, args=(message.execution_id,))
                worker.start()
                worker.join(30)
        original(message)

    handler.handle = handle
    chain = [stage("b0", "mark"), *[stage(f"b{i}", "mark", {f"b{i - 1}"}) for i in range(1, 5)]]
    wf = eng.run([stage("w", "hold"), *chain])
    assert entered == ["b2"]
    assert by_ref(wf, "w").status == (S.CANCELED if cancel else S.SUSPENDED), show(wf, eng)
    assert eng.mark.ran == [f"b{i}" for i in range(5)], f"the other branch stopped: {show(wf, eng)}"
    assert wf.status == (S.CANCELED if cancel else S.RUNNING), show(wf, eng)


@pytest.mark.parametrize(
    ("condition", "count", "taken"),
    [
        ("n == None or n > 3", None, True),
        ("n != None and n > 3", None, False),
        ("n == None or n > 3", 5, True),
        ("n == None or n > 3", 1, False),
    ],
)
def test_a_split_condition_can_guard_a_missing_value(
    repository: Any, queue: Any, caplog: Any, condition: str, count: int | None, taken: bool
) -> None:
    eng = Engine(repository, queue, {})
    context = {} if count is None else {"n": count}
    split = {"split_type": SplitType.OR, "split_conditions": {"b": condition, "c": "true"}}
    wf = eng.run([stage("a", "mark", None, context, **split), stage("b", "mark", {"a"}), stage("c", "mark", {"a"})])
    assert ("b" in eng.mark.ran) is taken, show(wf, eng)
    assert "Failed to evaluate split condition" not in caplog.text
    assert wf.status == S.SUCCEEDED


@pytest.mark.parametrize("live", [True, False])
def test_a_gated_stage_is_skipped_when_its_milestone_cannot_start_any_more(
    repository: Any, queue: Any, live: bool
) -> None:
    class Fails(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.terminal("no")

    eng = Engine(repository, queue, {"fails": Fails()})
    before = stage("before", "mark" if live else "fails", context={"failPipeline": False})
    gated = stage("gated", "mark", milestone_ref_id="ticket", milestone_status="SUCCEEDED")
    wf = eng.run([before, stage("ticket", "mark", {"before"}), gated])
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert by_ref(wf, "gated").status == (S.SUCCEEDED if live else S.SKIPPED), show(wf, eng)
    assert ("gated" in eng.mark.ran) == live


@pytest.mark.parametrize(
    ("join", "reached"),
    [("AND", False), ("OR", False), ("N_OF_M", False), ("DISCRIMINATOR", True), ("MULTI_MERGE", True)],
)
def test_a_gated_stage_follows_a_milestone_that_joins_a_halted_branch(
    repository: Any, queue: Any, join: str, reached: bool
) -> None:
    class Fails(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.terminal("no")

    eng = Engine(repository, queue, {"fails": Fails()})
    wf = eng.run(
        [
            stage("halts", "fails", context={"failPipeline": False}),
            stage("behind", "mark", {"halts"}),
            stage("other", "mark"),
            stage("ticket", "mark", {"behind", "other"}, join_type=JoinType[join], join_threshold=2),
            stage("gated", "mark", milestone_ref_id="ticket", milestone_status="SUCCEEDED"),
        ]
    )
    missed = join == "N_OF_M"
    waits = S.TERMINAL if missed else S.NOT_STARTED
    assert wf.status == (S.TERMINAL if missed else S.SUCCEEDED), show(wf, eng)
    assert by_ref(wf, "ticket").status == (S.SUCCEEDED if reached else waits), show(wf, eng)
    if not missed:
        assert by_ref(wf, "gated").status == (S.SUCCEEDED if reached else S.SKIPPED), show(wf, eng)
    assert ("gated" in eng.mark.ran) == reached


@pytest.mark.parametrize("milestone", ["ticket", "breaks"])
def test_a_gated_stage_waits_for_the_restart_of_the_stage_that_failed_before_its_milestone(
    repository: Any, queue: Any, monkeypatch: Any, milestone: str
) -> None:
    class FailsOnce(Task):
        runs = 0

        def execute(self, s: StageExecution) -> TaskResult:
            self.runs += 1
            return TaskResult.terminal("no") if self.runs == 1 else TaskResult.success()

    held: list[Any] = []
    original = CompleteWorkflowHandler.handle

    def handle(handler: Any, message: Any) -> None:
        if held:
            original(handler, message)
        else:
            held.append(message)
            queue.push(replace(message, message_id=None), timedelta(milliseconds=400))

    monkeypatch.setattr(CompleteWorkflowHandler, "handle", handle)
    eng = Engine(repository, queue, {"fails": FailsOnce()})
    wf = eng.run(
        [
            stage("breaks", "fails"),
            stage("ticket", "mark", {"breaks"}),
            stage("gated", "mark", milestone_ref_id=milestone, milestone_status="SUCCEEDED"),
            stage("after", "mark", {"gated"}),
        ]
    )
    assert wf.status == S.TERMINAL, show(wf, eng)
    assert by_ref(wf, "gated").status == S.NOT_STARTED, show(wf, eng)
    assert not eng.mark.ran, show(wf, eng)
    Orchestrator(queue, store=repository).restart(wf, by_ref(wf, "breaks").id)
    wf = eng.drive(wf.id)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert sorted(eng.mark.ran) == ["after", "gated", "ticket"], show(wf, eng)


class SlowerLater(RetryableTask):
    """Succeeds at once in its first run and at the sixth call of its second."""

    calls = 0

    def get_timeout(self) -> timedelta:
        return timedelta(seconds=20)

    def get_backoff_period(self, s: StageExecution, duration: timedelta) -> timedelta:
        return timedelta(milliseconds=60)

    def execute(self, s: StageExecution) -> TaskResult:
        self.calls += 1
        return TaskResult.success() if self.calls in (1, 7) else TaskResult.running()


@pytest.mark.parametrize("gated", [["behind"], ["behind", "early"]], ids=["one", "two"])
def test_a_reopened_workflow_that_failed_ends_when_only_gated_stages_are_left(
    repository: Any, queue: Any, gated: list[str]
) -> None:
    class Fails(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.terminal("no")

    eng = Engine(repository, queue, {"fails": Fails(), "slower": SlowerLater()})
    needs: dict[str, set[str]] = {"behind": {"other"}, "early": set()}
    gates = [stage(ref, "mark", needs[ref], milestone_ref_id="ticket", milestone_status="SUCCEEDED") for ref in gated]
    breaks = stage("breaks", ["mark", "mark", "mark", "fails"])
    wf = eng.run([stage("other", "slower"), breaks, stage("ticket", "mark", {"breaks"}), *gates])
    assert (wf.status, by_ref(wf, "other").status) == (S.TERMINAL, S.SUCCEEDED), show(wf, eng)
    Orchestrator(queue, store=repository).restart(wf, by_ref(wf, "other").id)
    wf = eng.drive(wf.id, timeout=8)
    assert (wf.status, by_ref(wf, "other").status) == (S.TERMINAL, S.SUCCEEDED), show(wf, eng)
    assert {by_ref(wf, ref).status for ref in gated} == {S.NOT_STARTED}, show(wf, eng)
    assert set(eng.mark.ran) == {"breaks"}, show(wf, eng)
