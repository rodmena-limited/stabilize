"""A multi-merge stage whose firings end differently, and the stages behind it."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, by_ref, show, stage

MERGE = JoinType.MULTI_MERGE


class Gives(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        if s.context.get("ends") == "stopped":
            return TaskResult.terminal("no")
        return TaskResult.success(outputs=dict(s.context.get("gives") or {}))


class Fires(Task):
    def __init__(self) -> None:
        self.triggers: list[str] = []

    def execute(self, s: StageExecution) -> TaskResult:
        self.triggers.append(str(s.context.get("_mm_trigger")))
        return TaskResult.success(outputs={"last": s.context.get("_mm_trigger")})


def _engine(repository: Any, queue: Any) -> tuple[Engine, Fires]:
    fires = Fires()
    return Engine(repository, queue, {"gives": Gives(), "fires": fires}), fires


def _gives(ref: str, needs: set[str] | None = None, **context: Any) -> StageExecution:
    return stage(ref, "gives", needs, context=context)


ALLOWED = {"stageEnabled": {"type": "expression", "expression": "allow == True"}}


@pytest.mark.parametrize(("first", "second"), [(False, True), (True, False), (False, False)])
def test_a_skipped_firing_neither_ends_the_stage_nor_undoes_one_that_ran(
    repository: Any, queue: Any, first: bool, second: bool
) -> None:
    engine, fires = _engine(repository, queue)
    a = _gives("a", gives={"allow": first})
    b = _gives("b", {"a"}, gives={"allow": second})
    merge = stage("m", "fires", {"a", "b"}, context=dict(ALLOWED), join_type=MERGE)
    wf = engine.run([a, b, merge, stage("after", "mark", {"m"})])
    ran = [ref for ref, allowed in (("a", first), ("b", second)) if allowed]
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert fires.triggers == ran
    assert by_ref(wf, "m").status == (S.SUCCEEDED if ran else S.SKIPPED), show(wf, engine)
    assert by_ref(wf, "m").outputs == ({"last": ran[-1]} if ran else {})
    assert engine.mark.ran == ["after"]


@pytest.mark.parametrize("last", ["succeeds", "stopped", "not chosen"])
def test_the_stages_behind_start_once_after_the_last_firing(repository: Any, queue: Any, last: str) -> None:
    engine, fires = _engine(repository, queue)
    chosen = "1 == 2" if last == "not chosen" else "1 == 1"
    start = stage("start", "gives", split_type=SplitType.OR, split_conditions={"c": chosen})
    c = _gives("c", {"start"}, ends=last)
    if last == "stopped":
        c.context["failPipeline"] = False
    stages = [
        start,
        _gives("a"),
        _gives("b", {"a"}),
        c,
        stage("m", "fires", {"a", "b", "c"}, join_type=MERGE),
        stage("after", "mark", {"m"}),
        stage("end", "mark", {"after"}),
    ]
    wf = engine.run(stages)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert sorted(fires.triggers) == (["a", "b", "c"] if last == "succeeds" else ["a", "b"]), show(wf, engine)
    assert engine.mark.ran == ["after", "end"], show(wf, engine)
    assert by_ref(wf, "after").context["last"] == fires.triggers[-1]


def test_a_milestone_behind_a_merge_that_waits_for_the_gated_stage_is_refused() -> None:
    stages = [
        stage("a", "mark"),
        stage("gated", "mark", milestone_ref_id="after", milestone_status="SUCCEEDED"),
        stage("m", "mark", {"a", "gated"}, join_type=MERGE),
        stage("after", "mark", {"m"}),
    ]
    with pytest.raises(ValueError, match="cannot start before 'gated'"):
        Workflow.create(application="repro", name="repro", stages=stages)


@pytest.mark.parametrize("status", ["SUCCEEDED", "NOT_STARTED", None])
def test_a_milestone_that_names_no_stage_is_refused(status: str | None) -> None:
    gated = stage("b", "mark", milestone_ref_id="typo", milestone_status=status)
    with pytest.raises(ValueError, match="'typo', which is no stage of this workflow"):
        Workflow.create(application="repro", name="repro", stages=[stage("a", "mark"), gated])
