"""Edges that carry no token: a split did not choose them, or the stage before them was pruned."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

PRUNED_FROM = "_pruned_from"
PRUNED = "_pruned"
JUMP_BYPASS = "_jump_bypass"


def is_dead_edge(stage: StageExecution, upstream: StageExecution) -> bool:
    """Whether the edge from `upstream` into `stage` carries no token.

    An edge is dead when the upstream split recorded this stage as one it did
    not activate, or when the upstream was itself pruned. The `_pruned` marker
    only counts alongside SKIPPED: a stage carrying the marker that ran anyway
    was reached by some other live edge and does carry a token.
    """
    if upstream.ref_id in (stage.context.get(PRUNED_FROM) or ()):
        return True
    return bool(upstream.context.get(PRUNED)) and upstream.status == WorkflowStatus.SKIPPED
