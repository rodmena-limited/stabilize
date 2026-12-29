from __future__ import annotations

from itertools import product
from typing import Any

import pytest

from stabilize import StageExecution, Workflow
from stabilize.dag.readiness import PredicatePhase, evaluate_readiness
from stabilize.handlers.complete_workflow import CompleteWorkflowHandler
from stabilize.handlers.jump_to_stage.reset import (
    last_outputs,
    reset_stage_to_skipped,
    reset_stage_to_succeeded,
    reset_stage_to_terminal,
)
from stabilize.models.stage import JoinType
from stabilize.models.stage.stage import CLAIM_MESSAGE
from stabilize.models.status import ACTIVE_STATUSES
from stabilize.models.status import WorkflowStatus as S
from stabilize.persistence.store.decision_defaults import DecisionDefaults
from stabilize.queue.messages import CompleteWorkflow
from tests.flow_engine import Engine, show, stage

ACTIVE = {S.RUNNING, S.PAUSED, S.SUSPENDED, S.BUFFERED}
MAY_CLOSE_A_MERGE = {S.CANCELED, S.STOPPED}


def _with(status: S, made: StageExecution) -> StageExecution:
    made.status = status
    return made


class _Recording(CompleteWorkflowHandler):
    pushed: list[Any]

    def push_marked(self, message: Any, handler_type: str, *pushes: Any) -> None:
        self.pushed.extend(pushes)


def _has_nothing_to_do(handler: _Recording, workflow: Workflow) -> bool:
    if workflow.status.is_complete or (workflow.status == S.PAUSED and not workflow.is_canceled):
        return True
    handler.pushed = []
    message = CompleteWorkflow(execution_type="PIPELINE", execution_id=workflow.id)
    return handler._determine_final_status(workflow, message) is None and not handler.pushed


@pytest.mark.parametrize("canceled", [False, True])
@pytest.mark.parametrize("status", [S.RUNNING, S.PAUSED, S.TERMINAL])
def test_a_workflow_is_withheld_only_while_completion_has_nothing_to_do(
    repository: Any, queue: Any, status: S, canceled: bool
) -> None:
    handler = _Recording(queue, repository)
    withheld = 0
    for first, second in product(S, S):
        child = stage("child", "mark")
        workflow = Workflow.create(
            application="decide",
            name="w",
            stages=[_with(first, stage("a", "mark")), _with(second, stage("b", "mark")), _with(S.RUNNING, child)],
        )
        child.parent_stage_id = workflow.stages[0].id
        workflow.status, workflow.is_canceled = status, canceled
        repository.store(workflow)
        read = repository.retrieve_to_complete(workflow.id)
        whole = repository.retrieve(workflow.id)
        case = f"{first} {second} in a {status} workflow, canceled={canceled}"
        if read is None:
            withheld += 1
            assert _has_nothing_to_do(handler, whole), f"withheld, but completion would act on {case}"
        else:
            assert {(s.ref_id, len(s.tasks)) for s in read.stages} == {("a", 1), ("b", 1), ("child", 1)}, case
            if {first, second} & ACTIVE and not canceled and not {first, second} & MAY_CLOSE_A_MERGE:
                assert not _has_nothing_to_do(handler, whole), f"read as a whole for nothing: {case}"
    assert bool(withheld) == (status == S.TERMINAL or not canceled)


MARKERS: dict[str, dict[str, Any]] = {
    "none": {},
    "jump": {"_jump_bypass": True},
    "pruned_from": {"_pruned_from": ["a"]},
    "dynamic": {"_mi_dynamic": True, "_mi_parent_ref_id": "a"},
    "slot": {"_concurrency_waiting_since": 1},
}


@pytest.mark.parametrize("marker", list(MARKERS))
@pytest.mark.parametrize("join", ["AND", "OR", "DISCRIMINATOR"])
def test_a_stage_is_withheld_only_while_its_join_waits(repository: Any, join: str, marker: str) -> None:
    withheld = 0
    for first, second in product(S, S):
        target = stage("c", "mark", {"a", "b"}, context=MARKERS[marker], join_type=JoinType[join])
        workflow = Workflow.create(
            application="decide",
            name="j",
            stages=[_with(first, stage("a", "mark")), _with(second, stage("b", "mark")), target],
        )
        repository.store(workflow)
        read = repository.retrieve_to_start(target.id, workflow.id)
        upstreams = repository.get_upstream_stages(workflow.id, "c")
        readiness = evaluate_readiness(target, upstreams, jump_bypass=marker == "jump")
        waits = readiness.phase == PredicatePhase.NOT_READY and bool({first, second} & ACTIVE_STATUSES)
        case = f"{join} over {first} {second} with {marker}: {readiness}"
        if read is None:
            withheld += 1
            assert waits, f"withheld, but the join would act: {case}"
        else:
            assert {s.ref_id for s in read.execution.stages} == {"a", "b", "c"} and len(read.tasks) == 1, case
            assert not (waits and join == "AND" and marker == "none"), f"read as a whole for nothing: {case}"
    assert bool(withheld) == (join == "AND" and marker == "none")


@pytest.mark.parametrize("place", ["branch", "child", "behind_child"])
def test_a_join_is_read_when_a_branch_has_halted_and_no_upstream_runs(repository: Any, place: str) -> None:
    for halted, upstream in product(S, ACTIVE_STATUSES):
        other, target = _with(halted, stage("other", "mark")), stage("c", "mark", {"a", "b"})
        first, second = _with(S.SUCCEEDED, stage("a", "mark")), _with(upstream, stage("b", "mark"))
        parent = _with(S.RUNNING, stage("parent", "mark"))
        workflow = Workflow.create(application="decide", name="h", stages=[parent, other, first, second, target])
        for child in {"branch": [], "child": [other], "behind_child": [first, second, target]}[place]:
            child.parent_stage_id = parent.id
        repository.store(workflow)
        read = repository.retrieve_to_start(target.id, workflow.id)
        expected = place == "branch" and halted.is_halt and upstream == S.NOT_STARTED
        assert (read is not None) == expected, f"{place}: beside {halted}, behind {upstream}"


def test_a_stage_that_runs_or_belongs_to_another_workflow_is_not_withheld(repository: Any) -> None:
    waiting, running = stage("b", "mark", {"a"}), _with(S.RUNNING, stage("c", "mark", {"a"}))
    workflow = Workflow.create(application="decide", name="o", stages=[stage("a", "mark"), waiting, running])
    repository.store(workflow)
    assert repository.retrieve_to_start(waiting.id, workflow.id) is None
    assert repository.retrieve_to_start(running.id, workflow.id).ref_id == "c"
    assert repository.retrieve_to_start(waiting.id, "another").ref_id == "b"
    with pytest.raises(ValueError, match="not found"):
        repository.retrieve_to_start("no-such-stage", workflow.id)


@pytest.mark.parametrize(
    ("status", "names", "context", "refs"),
    [
        (S.NOT_STARTED, ["mark"], {}, {"a", "c"}),
        (S.RUNNING, ["mark"], {}, {"c"}),
        (S.SUCCEEDED, ["mark"], {}, {"c"}),
        (S.SUCCEEDED, [], {}, {"c"}),
        (S.RUNNING, ["mark"], {CLAIM_MESSAGE: "m-1"}, {"a", "c"}),
        (S.RUNNING, [], {}, {"a", "c"}),
    ],
)
def test_a_stage_that_is_planned_comes_without_its_upstreams(
    repository: Any, status: S, names: list[str], context: dict[str, Any], refs: set[str]
) -> None:
    target = _with(status, stage("c", names, {"a"}, context=context))
    workflow = Workflow.create(application="decide", name="p", stages=[_with(S.SUCCEEDED, stage("a", "mark")), target])
    repository.store(workflow)
    read = repository.retrieve_to_start(target.id, workflow.id)
    assert {s.ref_id for s in read.execution.stages} == refs
    assert (read.status, len(read.tasks)) == (status, len(names))
    assert {s.ref_id for s in repository.retrieve_stage(target.id).execution.stages} == {"a", "c"}


@pytest.mark.parametrize("key", ["mutex_key", "deferred_choice_group"])
def test_stages_sharing_a_key_are_read_by_status(repository: Any, key: str) -> None:
    stages = [
        _with(S.RUNNING, stage("a", "mark", **{key: "k"})),
        _with(S.NOT_STARTED, stage("b", "mark", **{key: "k"})),
        _with(S.RUNNING, stage("c", "mark", **{key: "other"})),
        _with(S.RUNNING, stage("d", "mark")),
    ]
    workflow = Workflow.create(application="decide", name="s", stages=stages)
    other = Workflow.create(
        application="decide", name="s2", stages=[_with(S.RUNNING, stage("e", "mark", **{key: "k"}))]
    )
    repository.store(workflow)
    repository.store(other)
    for wanted, refs in (((S.RUNNING,), ["a"]), ((S.RUNNING, S.NOT_STARTED), ["a", "b"]), ((S.PAUSED,), [])):
        for read in (repository.retrieve_sharing, DecisionDefaults.retrieve_sharing.__get__(repository)):
            assert sorted(s.ref_id for s in read(workflow.id, key, "k", wanted)) == refs


def test_stages_do_not_share_an_arbitrary_column(repository: Any) -> None:
    with pytest.raises(ValueError, match="do not share"):
        repository.retrieve_sharing("w", "status", "RUNNING", (S.RUNNING,))


GRAPHS: dict[str, tuple[dict[str, set[str]], set[str]]] = {
    "none": ({"x": set(), "y": set()}, set()),
    "chain": ({"a": set(), "b": {"a"}, "x": {"b"}, "after": {"x"}}, {"a", "b"}),
    "diamond": ({"r": set(), "l": {"r"}, "m": {"r"}, "x": {"l", "m"}, "side": {"r"}}, {"r", "l", "m"}),
    "skip_level": ({"a": set(), "b": {"a"}, "x": {"a", "b"}}, {"a", "b"}),
    "cycle": ({"a": {"x"}, "x": {"a"}}, {"a"}),
    "dangling": ({"a": {"gone"}, "x": {"a", "gone"}}, {"a"}),
}


@pytest.mark.parametrize("graph", list(GRAPHS))
def test_outputs_come_from_every_ancestor_and_no_other_stage(repository: Any, graph: str) -> None:
    edges, ancestors = GRAPHS[graph]
    workflow = Workflow.create(
        application="decide", name="g", stages=[_with(S.SUCCEEDED, stage(ref, "mark")) for ref in edges]
    )
    for made in workflow.stages:
        made.outputs = {f"o_{made.ref_id}": 1}
        made.requisite_stage_ref_ids = edges[made.ref_id]
    repository.store(workflow)
    assert repository.get_merged_ancestor_outputs(workflow.id, "x") == {f"o_{ref}": 1 for ref in ancestors}
    assert repository.get_merged_ancestor_outputs(workflow.id, "no-such-stage") == {}


LAST = {"_last_complete_run": {"outputs": {"n": 1}, "readers": ["kept", "reset"]}}
ANY_READER = {"_last_complete_run": {"outputs": {"n": 1}, "readers": None}}


@pytest.mark.parametrize(
    ("status", "context", "outputs", "readers", "expected"),
    [
        (S.SUCCEEDED, {}, {"n": 2}, {"b", "a"}, ({"n": 2}, ["a", "b"])),
        (S.SUCCEEDED, LAST, {"n": 2}, {"a"}, ({"n": 2}, ["a"])),
        (S.SUCCEEDED, {}, {"n": 2}, set(), None),
        (S.SUCCEEDED, {}, {}, {"a"}, None),
        (S.RUNNING, LAST, {"n": 2}, {"a"}, ({"n": 1}, ["a", "kept"])),
        (S.NOT_STARTED, LAST, {}, set(), ({"n": 1}, ["kept"])),
        (S.RUNNING, ANY_READER, {"n": 2}, {"a"}, ({"n": 1}, ["a"])),
        (S.RUNNING, ANY_READER, {"n": 2}, set(), None),
        (S.RUNNING, {}, {"n": 2}, {"a"}, None),
        (S.CANCELED, LAST, {"n": 2}, {"a"}, ({"n": 1}, ["a", "kept"])),
        (S.SKIPPED, LAST, {}, set(), ({"n": 1}, ["kept"])),
        (S.CANCELED, {}, {"n": 2}, {"a"}, ({"n": 2}, ["a"])),
    ],
)
def test_a_reset_keeps_the_outputs_of_the_last_complete_run_for_their_readers(
    status: S, context: dict[str, Any], outputs: dict[str, Any], readers: set[str], expected: Any
) -> None:
    one = _with(status, stage("p", "mark", context=context))
    one.outputs = outputs
    kept = last_outputs(one, readers, {"reset"}).get("_last_complete_run")
    assert (kept and (kept["outputs"], kept["readers"])) == expected


@pytest.mark.parametrize(
    ("end", "stays"),
    [(reset_stage_to_skipped, True), (reset_stage_to_terminal, True), (reset_stage_to_succeeded, False)],
    ids=["skipped", "terminal", "succeeded"],
)
def test_a_jump_that_ends_a_stage_early_keeps_its_last_complete_run(end: Any, stays: bool) -> None:
    one = _with(S.RUNNING, stage("p", "mark", context=dict(LAST)))
    end(one, 1)
    assert ("_last_complete_run" in one.context) is stays


@pytest.mark.parametrize(
    ("status", "readers", "expected"),
    [
        (S.NOT_STARTED, None, {"n": 1}),
        (S.RUNNING, ["mid"], {"n": 1}),
        (S.RUNNING, ["other"], {"n": 2}),
        (S.SUCCEEDED, ["mid"], {"n": 2}),
        (S.FAILED_CONTINUE, ["mid"], {"n": 2}),
        (S.CANCELED, None, {"n": 1}),
        (S.SKIPPED, ["mid"], {"n": 1}),
        (S.STOPPED, ["other"], {"n": 2}),
    ],
)
def test_the_last_complete_run_is_read_while_a_stage_runs_again(
    repository: Any, status: S, readers: list[str] | None, expected: dict[str, int]
) -> None:
    again = _with(status, stage("again", "mark"))
    again.context["_last_complete_run"] = {"outputs": {"n": 1}, "readers": readers}
    again.outputs = {"n": 2}
    behind = [_with(S.SUCCEEDED, stage("mid", "mark", {"again"})), stage("x", "mark", {"mid"})]
    workflow = Workflow.create(application="decide", name="m", stages=[again, *behind])
    repository.store(workflow)
    assert repository.get_merged_ancestor_outputs(workflow.id, "x") == expected


def test_a_store_without_the_decision_reads_runs_a_workflow_the_same_way(
    repository: Any, queue: Any, monkeypatch: Any
) -> None:
    def run() -> tuple[str, list[str], dict[str, str]]:
        eng = Engine(repository, queue, {})
        body = [stage("a", "mark"), stage("b", "mark", {"a"}, mutex_key="m"), stage("c", "mark", {"a"}, mutex_key="m")]
        wf = eng.run([*body, stage("join", "mark", {"b", "c"})])
        assert not eng.errors, show(wf, eng)
        return wf.status.name, sorted(eng.mark.ran), {s.ref_id: s.status.name for s in wf.stages}

    own = run()
    for name in ("retrieve_to_complete", "retrieve_to_start", "retrieve_sharing"):
        assert name in vars(DecisionDefaults)
        monkeypatch.setattr(repository, name, getattr(DecisionDefaults, name).__get__(repository))
    assert run() == own
    assert own[0] == "SUCCEEDED" and own[1] == ["a", "b", "c", "join"]
