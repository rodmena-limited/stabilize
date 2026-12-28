"""What recovery reads for one tenant shows nothing of another."""

from __future__ import annotations

import time
from typing import Any

from stabilize import StageExecution, Workflow, WorkflowStatus
from stabilize.dag.concurrency import cancel_claim
from stabilize.queue.messages import CancelStage, CompleteWorkflow
from tests import test_tenant_isolation as isolation

tenancy_db = isolation.tenancy_db
tenants = isolation.tenants


def _with_an_open_stage(status: WorkflowStatus) -> Workflow:
    now = int(time.time() * 1000)
    workflow = Workflow.create(
        application="recovery",
        name="recovery",
        stages=[StageExecution(ref_id="open", type="repro", name="open", cancel_region="r")],
    )
    workflow.status, workflow.start_time, workflow.queue_table = status, now - 1000, "queue_messages"
    workflow.end_time = now if status.is_complete else None
    workflow.stages[0].status, workflow.stages[0].start_time = WorkflowStatus.SUSPENDED, now - 1000
    return workflow


def test_ended_workflows_with_an_open_stage(tenants: tuple[Any, Any]) -> None:
    a, b = tenants
    ended, running = (_with_an_open_stage(status) for status in (WorkflowStatus.TERMINAL, WorkflowStatus.RUNNING))
    a.store.store(ended)
    a.store.store(running)
    ask = ("queue_messages", None, 10)
    assert a.store.ended_ids_with_open_stages(*ask, ended.end_time) == [ended.id]
    assert a.store.ended_ids_with_open_stages(*ask, ended.end_time + 1) == []
    assert a.store.ended_ids_with_open_stages("another_queue", None, 10, 0) == []
    assert b.store.ended_ids_with_open_stages(*ask, 0) == [], "another tenant sees the workflow"


def test_requested_cancels_and_queued_messages(tenants: tuple[Any, Any]) -> None:
    a, b = tenants
    workflow = _with_an_open_stage(WorkflowStatus.RUNNING)
    a.store.store(workflow)
    stage_id, kind = workflow.stages[0].id, workflow.type.value
    with a.store.transaction(a.queue) as txn:
        txn.acquire_claim(workflow.id, cancel_claim(stage_id), stage_id)
        txn.push_message(CancelStage(execution_type=kind, execution_id=workflow.id, stage_id=stage_id))
        txn.push_message(CompleteWorkflow(execution_type=kind, execution_id=workflow.id))
    assert a.store.cancel_requests([workflow.id]) == {stage_id}
    assert a.store.recovery_page([workflow.id]).cancel_requests == {stage_id}
    assert b.store.cancel_requests([workflow.id]) == set(), "another tenant sees the requested cancel"
    assert b.store.recovery_page([workflow.id]).workflows == []
    queued = a.queue.pending_targets([workflow.id])
    assert (queued.stage_ends, queued.endings, queued.completions) == ({stage_id}, {workflow.id}, {workflow.id})
    hidden = b.queue.pending_targets([workflow.id])
    assert (hidden.executions, hidden.stage_ends) == (set(), set()), "another tenant sees the queued messages"
