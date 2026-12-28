from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.models.failure import stage_error
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow
    from stabilize.persistence.store import WorkflowStore


class EventRecordingMixin:
    _event_recorder: EventRecorder | None
    repository: WorkflowStore

    # ========== Event Recording ==========

    @property
    def event_recorder(self) -> EventRecorder | None:
        """The recorder of this handler, else the global one when it records the tenant of the handler's store."""
        if self._event_recorder is not None:
            return self._event_recorder
        from stabilize.events.recorder.instance import recorder_for

        return recorder_for(getattr(self.repository, "tenant", "") or "")

    def set_event_context(
        self,
        workflow_id: str,
        *,
        actor: str | None = None,
        causation_id: str | None = None,
    ) -> None:
        """Set event context for correlation tracking.

        Call this at the start of handler processing to establish
        correlation context for any events recorded during handling.

        Args:
            workflow_id: The workflow ID for correlation.
            actor: Who triggered this action, where a real identity is known.
                Defaults to "system".
            causation_id: The id of the event that caused this action.
        """
        from stabilize.events.recorder import set_event_context

        set_event_context(
            correlation_id=workflow_id,
            causation_id=causation_id,
            actor=actor or "system",
        )

    def record_status_transition(
        self,
        entity: str,
        entity_id: str,
        workflow_id: str,
        old_status: WorkflowStatus,
        new_status: WorkflowStatus,
        version: int,
    ) -> None:
        """Record status.changed inside the open store transaction, or inside the next one this thread opens."""
        recorder = self.event_recorder
        if recorder is None or not workflow_id or old_status == new_status:
            return
        from stabilize.events.base import EntityType

        recorder.record_status_change(
            EntityType(entity),
            entity_id,
            workflow_id,
            old_status,
            new_status,
            version=version,
            source_handler=type(self).__name__,
            held=True,
        )

    def record_stage_change(self, stage: StageExecution, old_status: WorkflowStatus) -> None:
        """status.changed for a status assigned without set_stage_status, and the event of the end if it is one.

        Call it inside the transaction that writes the status.
        """
        self.record_status_transition("stage", stage.id, stage.execution.id, old_status, stage.status, stage.version)
        if stage.status != old_status and stage.status.is_complete:
            self.record_stage_end(stage)

    def record_stage_end(self, stage: StageExecution) -> None:
        """The event for a stage's final status; call it inside the transaction that writes that status."""
        recorder = self.event_recorder
        if recorder is None:
            return
        self.set_event_context(stage.execution.id)
        source = type(self).__name__
        if stage.status.is_failure:
            error = stage_error(stage.context) or "Unknown error"
            recorder.record_stage_failed(stage, error=error, source_handler=source)
        elif stage.status == WorkflowStatus.SKIPPED:
            recorder.record_stage_skipped(stage, reason="Skipped", source_handler=source)
        elif stage.status == WorkflowStatus.CANCELED:
            recorder.record_stage_canceled(stage, source_handler=source)
        else:
            recorder.record_stage_completed(stage, source_handler=source)

    def record_workflow_start(self, workflow: Workflow, initial_stage_ids: list[str]) -> None:
        """workflow.created and workflow.started; call it inside the transaction that moves the workflow to RUNNING."""
        recorder = self.event_recorder
        if recorder is None:
            return
        self.set_event_context(workflow.id)
        source = type(self).__name__
        recorder.record_workflow_created(workflow, source_handler=source)
        recorder.record_workflow_started(workflow, initial_stage_ids=initial_stage_ids, source_handler=source)

    def record_workflow_end(self, workflow: Workflow, status: WorkflowStatus, error: str | None = None) -> None:
        """The event for a workflow's final status; call it inside the transaction that writes that status."""
        recorder = self.event_recorder
        if recorder is None:
            return
        self.set_event_context(workflow.id)
        source = type(self).__name__
        if status == WorkflowStatus.SUCCEEDED:
            recorder.record_workflow_completed(workflow, source_handler=source)
        elif status == WorkflowStatus.CANCELED:
            recorder.record_workflow_canceled(workflow, source_handler=source)
        else:
            recorder.record_workflow_failed(
                workflow, error=error or f"Workflow ended with status {status.name}", source_handler=source
            )

    def record_workflow_resumed(self, workflow: Workflow, source_handler: str) -> None:
        recorder = self.event_recorder
        if recorder is not None:
            recorder.record_workflow_resumed(workflow, source_handler=source_handler)
