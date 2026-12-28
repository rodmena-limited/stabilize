"""Milestone gates (WCP-18): what a gated stage waits for, and which gates can never open."""

from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING

from stabilize.dag.held import held_by, is_gated, waiting_for
from stabilize.dag.quorum import joins_that_will_fail
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Sequence

    from stabilize.models.stage import StageExecution

MILESTONE_WAITERS = "_milestone_waiters"


class Gate(Enum):
    OPEN = "open"
    WAIT = "wait"
    PASSED = "passed"
    MISSING = "missing"
    DEADLOCK = "deadlock"


def required_status(stage: StageExecution) -> WorkflowStatus:
    name = stage.milestone_status or ""
    status = WorkflowStatus.__members__.get(name)
    if status is None:
        raise ValueError(
            f"stage {stage.ref_id!r}: milestone_status {name!r} is not a status; "
            f"it must be one of {', '.join(WorkflowStatus.__members__)}"
        )
    return status


def gate_of(stage: StageExecution, stages: Sequence[StageExecution]) -> tuple[Gate, StageExecution | None]:
    """The state of the milestone gate in front of *stage*, and the milestone stage it reads.

    While the workflow is about to fail, no gate in front of a stage without a parent counts as passed. That
    includes a milestone behind an N-of-M join that will fail when its next branch arrives.
    """
    required = required_status(stage)
    milestone = next((s for s in stages if s.ref_id == stage.milestone_ref_id), None)
    if milestone is None:
        return Gate.MISSING, None
    if milestone.status == required:
        return Gate.OPEN, milestone
    if stage.parent_stage_id is None and is_failing(stages):
        return Gate.WAIT, milestone
    if milestone.status.is_complete or required == WorkflowStatus.NOT_STARTED:
        return Gate.PASSED, milestone
    if milestone.ref_id in waiting_for(stage, stages) or (required.is_complete and _is_child(stage, milestone)):
        return Gate.DEADLOCK, milestone
    halted = {s.ref_id for s in stages if s.status.is_halt}
    if milestone.status == WorkflowStatus.NOT_STARTED and halted and milestone.ref_id in held_by(halted, stages):
        failing = joins_that_will_fail(stage, stages) if stage.parent_stage_id is None else set()
        return Gate.WAIT if failing and milestone.ref_id in held_by(failing, stages) else Gate.PASSED, milestone
    return Gate.WAIT, milestone


def is_failing(stages: Sequence[StageExecution]) -> bool:
    """True when a stage without a parent is TERMINAL, which ends the workflow as TERMINAL."""
    return any(stage.status == WorkflowStatus.TERMINAL and stage.parent_stage_id is None for stage in stages)


def validate_milestones(stages: Sequence[StageExecution]) -> None:
    """Refuse an unknown milestone or status, and a milestone that cannot be reached before the stage it gates."""
    known = {stage.ref_id for stage in stages}
    for stage in stages:
        if stage.milestone_ref_id and stage.milestone_ref_id not in known:
            raise ValueError(
                f"stage {stage.ref_id!r} waits for milestone {stage.milestone_ref_id!r}, "
                "which is no stage of this workflow"
            )
        if not is_gated(stage) or required_status(stage) == WorkflowStatus.NOT_STARTED:
            continue
        if stage.milestone_ref_id in waiting_for(stage, stages):
            raise ValueError(
                f"stage {stage.ref_id!r} waits for milestone {stage.milestone_ref_id!r} to be "
                f"{stage.milestone_status}, and that stage cannot start before {stage.ref_id!r}"
            )


def register_waiter(milestone: StageExecution, stage_id: str) -> bool:
    """Record on *milestone* that a stage waits for its next status; False when it is recorded already."""
    waiters = dict(milestone.context.get(MILESTONE_WAITERS) or {})
    if waiters.get(stage_id) == milestone.status.name:
        return False
    waiters[stage_id] = milestone.status.name
    milestone.context[MILESTONE_WAITERS] = waiters
    return True


def take_waiters(stage: StageExecution) -> list[str]:
    """Remove and return the stages that wait for a status other than the one they recorded."""
    waiters = stage.context.get(MILESTONE_WAITERS)
    if not isinstance(waiters, dict):
        return []
    due = sorted(stage_id for stage_id, seen in waiters.items() if seen != stage.status.name)
    kept = {stage_id: seen for stage_id, seen in waiters.items() if seen == stage.status.name}
    if kept:
        stage.context[MILESTONE_WAITERS] = kept
    else:
        stage.context.pop(MILESTONE_WAITERS, None)
    return due


def _is_child(stage: StageExecution, milestone: StageExecution) -> bool:
    return stage.parent_stage_id is not None and stage.parent_stage_id == milestone.id
