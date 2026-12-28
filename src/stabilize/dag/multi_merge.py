"""What a multi-merge stage (WCP-8) has fired for, and whether the stages behind it have to wait for more.

A multi-merge stage runs once for each upstream. Between two runs its status is the one the last run ended
with, and ``_mm_open`` in its context says that an upstream can still start another run.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.dag.edges import is_dead_edge
from stabilize.models.stage.enums import JoinType
from stabilize.models.status import CONTINUABLE_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable

    from stabilize.models.stage import StageExecution

MM_CONSUMED = "_mm_consumed"
MM_TRIGGER = "_mm_trigger"
MM_FIRINGS = "_mm_firings"
MM_OPEN = "_mm_open"
MM_DUE = "_mm_due"
MM_LAST = "_mm_last"


def is_open(stage: StageExecution) -> bool:
    """True for a multi-merge stage that is between two runs, or that waits for the upstream of the next one."""
    return (
        stage.join_type == JoinType.MULTI_MERGE
        and stage.status in CONTINUABLE_STATUSES
        and bool(stage.context.get(MM_OPEN))
    )


def is_armed(stage: StageExecution) -> bool:
    """True for a multi-merge stage that has run before and is reset for the run of its next upstream."""
    return (
        stage.join_type == JoinType.MULTI_MERGE
        and stage.status == WorkflowStatus.NOT_STARTED
        and bool(stage.context.get(MM_FIRINGS))
    )


def has_passed(upstream: StageExecution) -> bool:
    """True when a stage behind *upstream* need not wait for it any more."""
    return upstream.status in CONTINUABLE_STATUSES and not is_open(upstream)


def unfired(stage: StageExecution, upstreams: Iterable[StageExecution]) -> list[StageExecution]:
    """The upstreams with a live edge that have started no run of *stage* and have not halted, by ref_id."""
    consumed = set(stage.context.get(MM_CONSUMED) or ())
    return sorted(
        (u for u in upstreams if u.ref_id not in consumed and not u.status.is_halt and not is_dead_edge(stage, u)),
        key=lambda upstream: upstream.ref_id,
    )


def multi_merge_candidates(stage: StageExecution, upstream_stages: Iterable[StageExecution]) -> list[str]:
    """Live upstreams whose completion this stage has not yet fired for.

    Ordered by ref_id so the firing sequence is reproducible. Only live
    upstreams count: a pruned branch never carried a token.
    """
    return [upstream.ref_id for upstream in unfired(stage, upstream_stages) if has_passed(upstream)]


def fires_again_from(stage: StageExecution, upstreams: Iterable[StageExecution]) -> bool:
    """True for a multi-merge stage that has ended a run and has a completed upstream it has not fired for.

    A stage that was skipped fires again only while it is open.
    """
    if stage.join_type != JoinType.MULTI_MERGE:
        return False
    ran = stage.status in (WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED_CONTINUE)
    return (ran or is_open(stage)) and bool(multi_merge_candidates(stage, upstreams))


def consume(stage: StageExecution, trigger: str) -> None:
    """Record that the completion of *trigger* has started, or would have started, a run of *stage*."""
    consumed = list(stage.context.get(MM_CONSUMED) or ())
    if trigger not in consumed:
        consumed.append(trigger)
    stage.context[MM_CONSUMED] = consumed
