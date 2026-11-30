"""The one upstream edge an instance added at run time does not wait on (WCP-15)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

MI_DYNAMIC = "_mi_dynamic"
MI_PARENT_REF = "_mi_parent_ref_id"


def is_running_dynamic_parent(stage: StageExecution, upstream: StageExecution) -> bool:
    """Whether `upstream` is the running dynamic multi-instance parent `stage` was added to at run time."""
    if stage.context.get(MI_DYNAMIC) is not True or stage.context.get(MI_PARENT_REF) != upstream.ref_id:
        return False
    config = upstream.mi_config
    return config is not None and config.allow_dynamic and upstream.status == WorkflowStatus.RUNNING
