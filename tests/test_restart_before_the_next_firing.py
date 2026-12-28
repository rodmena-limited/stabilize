"""An upstream of a multi-merge stage is restarted after it completed and before the stage has run for it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

from stabilize import StageExecution, TaskResult
from stabilize.models.stage import JoinType, SplitType, SyntheticStageOwner
from stabilize.models.status import WorkflowStatus as S
from stabilize.queue.messages import StartStage
from tests.flow_engine import Engine, by_ref, show, stage
from tests.test_multi_merge_firings import Fires
from tests.test_restarted_winners import Changes, _restart

SECOND_RUN = {
    "succeeds": TaskResult.success(outputs={"go": True}),
    "is-stopped": TaskResult.terminal("no"),
    "chooses-another": TaskResult.success(outputs={"go": False}),
    "fails": TaskResult.terminal("no"),
}
CASES = [(second, late) for second in SECOND_RUN for late in (False, True)]


def _stages(second: str) -> list[StageExecution]:
    stops = {} if second == "fails" else {"failPipeline": False}
    chosen = {"m": "go == True", "other": "1 == 1"}
    b = stage("b", "changes", {"a"}, stops, split_type=SplitType.OR, split_conditions=chosen)
    merge = stage("m", "fires", {"a", "b"}, join_type=JoinType.MULTI_MERGE)
    child = stage("m-before", "mark", synthetic_stage_owner=SyntheticStageOwner.STAGE_BEFORE, parent_stage_id=merge.id)
    return [stage("a", "mark"), b, stage("other", "mark", {"b"}), merge, child, stage("after", "mark", {"m"})]


def _again(message: StartStage) -> StartStage:
    return StartStage(
        execution_type=message.execution_type,
        execution_id=message.execution_id,
        stage_id=message.stage_id,
        triggering_upstream_ref_id=message.triggering_upstream_ref_id,
    )


@pytest.mark.parametrize(("second", "late"), CASES)
def test_the_merge_keeps_its_last_run_when_the_restarted_upstream_does_not_reach_it(
    file_repository: Any, file_queue: Any, monkeypatch: Any, second: str, late: bool
) -> None:
    fires = Fires()
    changes = Changes(TaskResult.success(outputs={"go": True}), SECOND_RUN[second])
    engine = Engine(file_repository, file_queue, {"fires": fires, "changes": changes}, max_stage_wait_retries=400)
    wid = engine.start(_stages(second))
    first = file_repository.retrieve(wid)
    b, merge = by_ref(first, "b"), by_ref(first, "m")
    restarted: list[bool] = []
    handler = engine.processor._handlers[StartStage]
    handle = handler.handle
    seen: list[S] = []

    def deliver(message: StartStage) -> None:
        now = file_repository.retrieve(wid)
        if message.stage_id != merge.id or not fires.triggers or by_ref(now, "m").status != S.NOT_STARTED:
            handle(message)
            return
        if not restarted:
            _restart(engine, now, "b")
            restarted.append(True)
        state = by_ref(now, "b")
        ran_again = state.tasks[0].generation > b.tasks[0].generation
        if not ran_again or (late and not state.status.is_complete):
            file_queue.push(_again(message), timedelta(milliseconds=20))
            return
        seen.append(state.status)
        handle(message)

    monkeypatch.setattr(handler, "handle", deliver)
    engine.drive(wid, timeout=8)
    engine.processor.process_all(timeout=2)
    wf = file_repository.retrieve(wid)
    ran = ["a", "b"] if second == "succeeds" else ["a"]
    assert restarted and seen, show(wf, engine)
    assert fires.triggers == ran, show(wf, engine)
    assert len(seen) < 6, f"{len(seen)} StartStage messages for the merge after the restart"
    if second == "fails":
        assert wf.status == S.TERMINAL, show(wf, engine)
        assert by_ref(wf, "m").status in (S.NOT_STARTED, S.SUCCEEDED), show(wf, engine)
        return
    merged = by_ref(wf, "m")
    assert (wf.status, merged.status) == (S.SUCCEEDED, S.SUCCEEDED), show(wf, engine)
    assert merged.outputs == {"last": ran[-1]} and merged.start_time and merged.end_time
    assert [task.status for task in merged.tasks] == [S.SUCCEEDED]
    assert by_ref(wf, "m-before").status == S.SUCCEEDED
    assert [firing["trigger"] for firing in merged.context.get("_mm_firings", [])] == ran[:-1]
    assert engine.mark.ran.count("after") == 1 and by_ref(wf, "after").context["last"] == ran[-1], show(wf, engine)
