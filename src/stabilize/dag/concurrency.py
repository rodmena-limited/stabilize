"""Stage concurrency groups: context keys, claim keys, the statuses that hold a slot, and build-time validation."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable

    from stabilize.models.stage import StageExecution

KEY = "_concurrency_key"
LIMIT = "_concurrency_limit"
WAITING = "_concurrency_waiting_since"
CANCEL_CLAIM_PREFIX = "cancel:"

OCCUPYING = frozenset(
    {WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.REDIRECT}
)
OCCUPYING_NAMES = tuple(sorted(status.name for status in OCCUPYING))


def usable_limit(limit: Any) -> bool:
    return isinstance(limit, int) and not isinstance(limit, bool) and limit >= 1


def group_of(stage: StageExecution) -> tuple[str, int] | None:
    key = stage.context.get(KEY)
    limit = stage.context.get(LIMIT)
    if not isinstance(key, str) or not key:
        return None
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        return None
    return key, limit


def waits_for_slot(stage: StageExecution) -> bool:
    return stage.status == WorkflowStatus.NOT_STARTED and WAITING in stage.context


def lock_key(execution_id: str, key: str) -> str:
    return f"stage-slots\x1f{execution_id}\x1f{key}"


def mutex_claim(mutex_key: str) -> str:
    return f"mutex:{mutex_key}"


def cancel_claim(stage_id: str) -> str:
    """The claim that records a cancel requested for a stage and not yet handled."""
    return f"{CANCEL_CLAIM_PREFIX}{stage_id}"


def instance_group(parent_ref_id: str) -> str:
    return f"mi:{parent_ref_id}"


def require_max_concurrency(max_concurrency: Any) -> int:
    if isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int) or max_concurrency < 0:
        raise ValueError(f"max_concurrency must be 0 (no limit) or a positive integer, got {max_concurrency!r}")
    return max_concurrency


def validate_concurrency_groups(stages: Iterable[StageExecution]) -> None:
    declared: dict[str, tuple[int, str]] = {}
    for stage in stages:
        key = stage.concurrency_key if stage.concurrency_key is not None else stage.context.get(KEY)
        limit = stage.concurrency_limit or stage.context.get(LIMIT, 0)
        if key is None:
            if limit:
                raise ValueError(
                    f"stage {stage.ref_id!r} declares concurrency_limit {limit!r} without a concurrency_key"
                )
            continue
        if not isinstance(key, str) or not key:
            raise ValueError(f"stage {stage.ref_id!r} declares concurrency_key {key!r}; a key is a non-empty string")
        if not usable_limit(limit):
            raise ValueError(
                f"stage {stage.ref_id!r} declares concurrency_key {key!r} with concurrency_limit {limit!r}; "
                "the limit is an integer of 1 or more"
            )
        first = declared.setdefault(key, (limit, stage.ref_id))
        if first[0] != limit:
            raise ValueError(
                f"concurrency_key {key!r} is declared with concurrency_limit {first[0]} by stage {first[1]!r} "
                f"and {limit} by stage {stage.ref_id!r}; one key has one limit"
            )
        stage.concurrency_key = key
        stage.concurrency_limit = limit
        stage.context[KEY] = key
        stage.context[LIMIT] = limit
