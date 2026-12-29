"""Workflows that ran to their end beside a region that was canceled (WCP-25)."""

from __future__ import annotations

from copy import copy
from typing import TYPE_CHECKING

from stabilize.dag.held import cut_off, held_by
from stabilize.dag.multi_merge import has_passed
from stabilize.models.status import RUN_COMPLETE_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Sequence

    from stabilize.models.stage import StageExecution


def with_whole_regions(stages: Sequence[StageExecution]) -> list[StageExecution]:
    """*stages*, where a region with a canceled stage is canceled as a whole.

    CancelRegion sends one CancelStage for each stage. A stage of such a region that can never start because
    another one halted is shown as CANCELED in a copy, whether its own CancelStage has been handled or not.
    """
    regions = {s.cancel_region for s in stages if s.status == WorkflowStatus.CANCELED and s.cancel_region}
    waiting = {s.ref_id for s in stages if s.status == WorkflowStatus.NOT_STARTED and s.cancel_region in regions}
    if not waiting:
        return list(stages)
    waiting &= cut_off(stages)
    return [_canceled(stage) if stage.ref_id in waiting else stage for stage in stages]


def _canceled(stage: StageExecution) -> StageExecution:
    shown = copy(stage)
    shown.status = WorkflowStatus.CANCELED
    return shown


def ran_beside_its_region(stages: Sequence[StageExecution]) -> bool:
    """True when each canceled stage belongs to a region, and no other stage was kept from its start by them.

    Each other stage has completed, was stopped, or waits behind a stopped one. At least one stage that no
    stage waits for ran to its end.
    """
    canceled = [stage for stage in stages if stage.status == WorkflowStatus.CANCELED]
    if not canceled or not all(stage.cancel_region for stage in canceled):
        return False
    stopped = {stage.ref_id for stage in stages if stage.status == WorkflowStatus.STOPPED}
    settled = {s.ref_id for s in canceled} | (held_by(stopped, stages) if stopped else set())
    if not all(has_passed(stage) or stage.ref_id in settled for stage in stages):
        return False
    followed = {ref_id for stage in stages for ref_id in stage.requisite_stage_ref_ids}
    return any(stage.status in RUN_COMPLETE_STATUSES for stage in stages if stage.ref_id not in followed)
