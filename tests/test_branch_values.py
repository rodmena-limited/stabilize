"""What a reducer collects at a join: one value for each branch, wherever in the branch it was produced."""

from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.stage import JoinType, SplitType
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, by_ref, show, stage


class Gives(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        return TaskResult.success(outputs=dict(s.context.get("gives") or {}))


def _gives(ref: str, needs: set[str] | None = None, score: int | None = None, **kw: Any) -> StageExecution:
    return stage(ref, "gives", needs, context={"gives": {} if score is None else {"score": score}}, **kw)


def _join(needs: set[str], reducer: str = "collect", **kw: Any) -> StageExecution:
    return stage("join", "mark", needs, output_reducers={"score": reducer}, **kw)


def _flow(name: str) -> tuple[list[StageExecution], Any]:
    return {
        "each branch gives its nearest value": (
            [_gives("a1", None, 1), _gives("a2", {"a1"}, 2), _gives("a3", {"a2"}), _gives("b", None, 9)]
            + [_join({"a3", "b"})],
            [2, 9],
        ),
        "a value reached through two branches counts once": (
            [_gives("s", None, 5), _gives("a", {"s"}), _gives("b", {"s"}), _join({"a", "b"})],
            [5],
        ),
        "a value that another branch replaced is left out": (
            [_gives("s", None, 5), _gives("a", {"s"}, 7), _gives("b", {"s"}), _join({"a", "b"})],
            [7],
        ),
        "a branch without the key gives nothing": ([_gives("a", None, 3), _gives("b"), _join({"a", "b"})], [3]),
        "a branch that was not chosen gives nothing": (
            [
                _gives("a", None, 4),
                _gives("s", None, 8, split_type=SplitType.OR, split_conditions={"b": "1 == 2"}),
                _gives("b", {"s"}),
                _join({"a", "b"}, join_type=JoinType.OR),
            ],
            [4],
        ),
    }[name]


@pytest.mark.parametrize(
    "name",
    [
        "each branch gives its nearest value",
        "a value reached through two branches counts once",
        "a value that another branch replaced is left out",
        "a branch without the key gives nothing",
        "a branch that was not chosen gives nothing",
    ],
)
def test_a_reducer_gets_one_value_for_each_branch(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.setenv("STABILIZE_MERGE_STRICT", "1")
    stages, expected = _flow(name)
    engine = Engine(repository, queue, {"gives": Gives()})
    wf = engine.run(stages)
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert by_ref(wf, "join").context["score"] == expected


def test_a_key_without_a_reducer_still_fails_a_strict_merge(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STABILIZE_MERGE_STRICT", "1")
    engine = Engine(repository, queue, {"gives": Gives()})
    stages = [_gives("a", None, 1), _gives("b", None, 2)]
    stages[0].context["gives"]["other"], stages[1].context["gives"]["other"] = 1, 2
    wf = engine.run([*stages, _join({"a", "b"}, "sum")])
    assert wf.status == S.TERMINAL, show(wf, engine)
    assert "'other'" in str(by_ref(wf, "join").context["exception"])


def test_the_declared_value_of_a_reduced_key_applies_when_no_branch_gives_one(repository: Any, queue: Any) -> None:
    engine = Engine(repository, queue, {"gives": Gives()})
    join = _join({"a", "b"}, "sum")
    join.context["score"] = 0
    wf = engine.run([_gives("a"), _gives("b"), join])
    assert wf.status == S.SUCCEEDED, show(wf, engine)
    assert by_ref(wf, "join").context["score"] == 0
