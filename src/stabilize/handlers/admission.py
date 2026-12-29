"""Admission of workflows whose pipeline config limits concurrent executions.

StartWorkflow and StartWaitingWorkflows both decide inside one store
transaction that first takes the config's admission lock
(StoreTransaction.lock_admission), so the number of taken slots they read cannot change
before their status write commits.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize import metrics
from stabilize.handlers.never_started import cancel_never_started
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store import WorkflowCriteria
from stabilize.persistence.store.waiting import Waiting
from stabilize.queue.messages import StartStage, StartWaitingWorkflows
from stabilize.queue.ownership import queue_table_name

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import StoreTransaction

logger = logging.getLogger(__name__)


_UNSUPPORTED_WARNED: set[str] = set()


def try_lock_admission(txn: StoreTransaction, key: str) -> bool:
    """Take the admission lock; False when the store's transactions do not support admission control."""
    try:
        txn.lock_admission(key)
    except NotImplementedError:
        name = type(txn).__name__
        if name not in _UNSUPPORTED_WARNED:
            _UNSUPPORTED_WARNED.add(name)
            logger.warning("%s has no admission lock: limitConcurrent is not enforced on this store", name)
        return False
    return True


def limits_concurrency(execution: Workflow) -> bool:
    return bool(
        execution.is_limit_concurrent and execution.pipeline_config_id and execution.max_concurrent_executions > 0
    )


def start_running(
    handler: Any, txn: StoreTransaction, execution: Workflow, initial_stages: list[StageExecution]
) -> None:
    execution.start_time = handler.current_time_millis()
    execution.queue_table = execution.queue_table or queue_table_name(handler.queue)
    for stage in initial_stages:
        txn.push_message(
            StartStage(
                execution_type=execution.type.value,
                execution_id=execution.id,
                stage_id=stage.id,
            )
        )
    handler.claim_workflow_status(txn, execution, WorkflowStatus.RUNNING)
    metrics.increment("workflow_count", application=execution.application)


NO_INITIAL_STAGES = "Workflow has no initial stages"
EXPIRED = "Could not begin execution before start time expiry"
PURGED = "Queue purged by keepWaitingPipelines=False policy"


PROMOTION_BATCH = 100


def promote_waiting(handler: Any, config_id: str, purge: bool, message: Any) -> tuple[list[Any], list[Any]]:
    """Start the oldest BUFFERED workflows of config_id up to the free slots; cancel the rest when purging.

    Returns the started (workflow, initial stages) pairs and the canceled
    (workflow, reason) pairs; the reason is None for a workflow that was
    already flagged canceled and keeps who canceled it.

    One transaction that holds the admission lock reads the line, loads the workflows whose status it
    changes and changes it. It handles at most PROMOTION_BATCH of them and queues another promotion when
    there were that many. A purge changes the whole line, so it loads the workflows before it takes the lock.
    When a slot stays free, the queue tables of other waiting workflows of the config are woken.
    """
    repository = handler.repository
    table = queue_table_name(handler.queue)
    loaded = _load_line(handler, config_id, table) if purge else {}
    started: list[tuple[Workflow, list[StageExecution]]] = []
    canceled: list[tuple[Workflow, str | None]] = []
    failed: list[Workflow] = []
    with repository.transaction(handler.queue) as txn:
        now = handler.current_time_millis()
        locked = try_lock_admission(txn, config_id)
        if locked:
            running = txn.count_running(config_id)
            most = None if purge else PROMOTION_BATCH
            line = txn.waiting_line(config_id, table, now=now, running=None if purge else running, most=most)
        else:
            running = _holding_a_slot(repository, config_id)
            waiting = _by_status(repository, config_id, WorkflowStatus.BUFFERED)
            line = [Waiting(one, None, False, False) for one in sorted(w.id for w in waiting)]
        for row in line:
            if not (purge or row.leaves or row.fits(running)):
                continue
            execution = loaded.get(row.id) or repository.retrieve(row.id)
            execution.is_canceled = execution.is_canceled or row.is_canceled
            limit = execution.max_concurrent_executions
            free = limit <= 0 or running < limit
            expired = execution.start_time_expiry is not None and now > execution.start_time_expiry
            if execution.is_canceled or expired or (not free and purge):
                reason = None if execution.is_canceled else (EXPIRED if expired else PURGED)
                if reason is not None:
                    execution.cancel("system", reason)
                execution.end_time = now
                if reason is None:
                    cancel_never_started(handler, txn, execution, now)
                handler.claim_workflow_status(txn, execution, WorkflowStatus.CANCELED)
                canceled.append((execution, reason))
                continue
            if not free:
                continue
            initial = execution.initial_stages()
            if not initial:
                handler.claim_workflow_status(txn, execution, WorkflowStatus.RUNNING)
                execution.end_time = now
                handler.claim_workflow_status(txn, execution, WorkflowStatus.TERMINAL)
                failed.append(execution)
                continue
            start_running(handler, txn, execution, initial)
            running += 1
            started.append((execution, initial))
        if locked:
            if not purge and len(line) >= PROMOTION_BATCH and (started or canceled or failed):
                txn.push_message(StartWaitingWorkflows(pipeline_config_id=config_id, purge_queue=False))
            txn.wake_other_tables(config_id, table, now=now, running=running)
        if message.message_id:
            txn.mark_message_processed(
                message_id=message.message_id,
                handler_type="StartWaitingWorkflows",
                execution_id=None,
            )
        for execution, initial in started:
            handler.record_workflow_start(execution, [s.id for s in initial])
        for execution, _reason in canceled:
            handler.record_workflow_end(execution, WorkflowStatus.CANCELED)
        for execution in failed:
            handler.record_workflow_end(execution, WorkflowStatus.TERMINAL, NO_INITIAL_STAGES)
    return started, canceled


def _load_line(handler: Any, config_id: str, table: str) -> dict[str, Workflow]:
    repository = handler.repository
    try:
        with repository.transaction(handler.queue) as txn:
            ids = txn.buffered_ids(config_id, queue_table=table)
    except NotImplementedError:
        return {}
    return {one: repository.retrieve(one) for one in ids}


def _holding_a_slot(repository: Any, config_id: str) -> int:
    running = sum(1 for _ in _by_status(repository, config_id, WorkflowStatus.RUNNING))
    paused = _by_status(repository, config_id, WorkflowStatus.PAUSED)
    return running + sum(1 for one in paused if one.start_time is not None)


def _by_status(repository: Any, config_id: str, status: WorkflowStatus) -> Any:
    return repository.retrieve_by_pipeline_config_id(config_id, WorkflowCriteria(statuses={status}, page_size=None))
