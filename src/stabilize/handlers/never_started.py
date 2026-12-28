"""The stages that a canceled workflow leaves without a start."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import StoreTransaction


def cancel_never_started(handler: Any, txn: StoreTransaction, workflow: Workflow, end_time: int) -> None:
    """End each NOT_STARTED stage of *workflow* and its tasks as CANCELED, in the transaction that ends the workflow."""
    for stage in workflow.stages:
        if stage.status != WorkflowStatus.NOT_STARTED:
            continue
        for task in stage.tasks:
            if task.status == WorkflowStatus.NOT_STARTED:
                handler.set_task_status(task, WorkflowStatus.CANCELED)
                task.end_time = end_time
        handler.set_stage_status(stage, WorkflowStatus.CANCELED)
        stage.end_time = end_time
        txn.store_stage(stage)
        handler.record_stage_end(stage)
