"""Sets of statuses that the store's statements select by."""

from __future__ import annotations

from stabilize.models.status import WorkflowStatus

PAUSABLE = (WorkflowStatus.RUNNING, WorkflowStatus.NOT_STARTED, WorkflowStatus.BUFFERED)
OPEN_STAGE_NAMES = ("BUFFERED", "PAUSED", "RUNNING", "SUSPENDED")
ENDED_NAMES = tuple(sorted(status.name for status in WorkflowStatus if status.is_complete))
