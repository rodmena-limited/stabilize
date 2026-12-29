"""A recovery pass's first look at a page of workflows, read with a fixed number of statements.

The page answers the questions plan_running_workflow asks of the queue and the store. A workflow the page
shows to be stale, or to need no message, is reported from the page. Every other workflow is examined on its
own by WorkflowRecovery, against the live queue and under the recovery lock.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from stabilize.models.status import WorkflowStatus
from stabilize.persistence.recovery_page import RecoveryPage
from stabilize.queue.pending_targets import PendingTargets
from stabilize.recovery_plan import plan_running_workflow
from stabilize.recovery_queue import PendingView, QueueView
from stabilize.recovery_result import RecoveryResult

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.models.workflow import Workflow

logger = logging.getLogger(__name__)

NOTHING_TO_PUSH = "No recovery messages to push"
ALREADY_QUEUED = "A message is already queued"


class StoreView:
    """The store lookups recovery makes per workflow, answered from one page read."""

    def __init__(self, page: RecoveryPage) -> None:
        self._page = page

    def is_message_processed(self, message_id: str) -> bool:
        return message_id in self._page.processed_claims

    def pending_signals(self, execution_id: str, stage_ref_id: str) -> list[dict[str, Any]]:
        if (execution_id, stage_ref_id) not in self._page.signalled:
            return []
        return [{"id": 0, "signal_name": "", "signal_data": {}, "user": ""}]

    def pending_signal_latest_ms(self, execution_id: str) -> int | None:
        times = [ms for (owner, _), ms in self._page.signalled.items() if owner == execution_id]
        return max(times) if times else None

    def cancel_requests(self, execution_ids: list[str]) -> set[str]:
        return self._page.cancel_requests


def read_page(store: Any, queue: Any, execution_ids: list[str]) -> tuple[list[Workflow], PendingView, StoreView] | None:
    """One page with its views, or None when this store or queue cannot read one."""
    page_of = getattr(store, "recovery_page", None)
    targets_of = getattr(queue, "pending_targets", None)
    if not callable(page_of) or not callable(targets_of):
        return None
    page = page_of(execution_ids)
    targets = targets_of(execution_ids)
    if not isinstance(page, RecoveryPage) or not isinstance(targets, PendingTargets):
        return None
    return page.workflows, QueueView(targets), StoreView(page)


def decide(
    workflow: Workflow,
    queue: PendingView,
    store: StoreView,
    stale_of: Callable[[Workflow, Any], RecoveryResult | None],
) -> RecoveryResult | None:
    """What the page alone settles for *workflow*; None when it has to be examined on its own."""
    if workflow.status == WorkflowStatus.BUFFERED and not workflow.is_canceled:
        return None
    stale = stale_of(workflow, store)
    if stale is not None:
        return stale
    if workflow.status == WorkflowStatus.NOT_STARTED and not workflow.is_canceled:
        if queue.has_pending_message_for_execution(workflow.id):
            return RecoveryResult(workflow_id=workflow.id, status="skipped", message=ALREADY_QUEUED)
        return None
    if plan_running_workflow(workflow, queue, store):
        return None
    return RecoveryResult(workflow_id=workflow.id, status="skipped", message=NOTHING_TO_PUSH)


def scan(
    store: Any,
    queue: Any,
    execution_ids: list[str],
    stale_of: Callable[[Workflow, Any], RecoveryResult | None],
) -> list[tuple[Workflow, RecoveryResult | None]]:
    """Each workflow of the page beside the result the page settles for it, None where it settles none."""
    try:
        read = read_page(store, queue, execution_ids)
    except Exception as exc:
        logger.warning("Recovery could not read a page of %d workflows at once: %s", len(execution_ids), exc)
        read = None
    if read is not None:
        workflows, queue_view, store_view = read
        return [(workflow, decide(workflow, queue_view, store_view, stale_of)) for workflow in workflows]
    out: list[tuple[Workflow, RecoveryResult | None]] = []
    for workflow_id in execution_ids:
        try:
            out.append((store.retrieve(workflow_id), None))
        except Exception as exc:
            logger.warning("Recovery could not load workflow %s: %s", workflow_id, exc)
    return out
