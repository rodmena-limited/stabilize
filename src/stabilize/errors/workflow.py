"""Workflow, stage, and queue errors."""

from __future__ import annotations

from stabilize.errors.base import StabilizeError


class WorkflowError(StabilizeError):
    """Workflow-level error.

    Raised for workflow-level issues:
    - Workflow not found
    - Invalid workflow state
    - Workflow already complete

    Contains the execution ID for troubleshooting.
    """

    code: int = 300

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        cause: Exception | None = None,
        execution_id: str | None = None,
    ) -> None:
        super().__init__(message, code=code, cause=cause)
        self.execution_id = execution_id


class WorkflowNotFoundError(WorkflowError):
    """Workflow not found.

    Raised when attempting to retrieve a non-existent workflow.
    """

    code: int = 301

    def __init__(
        self,
        execution_id: str,
        *,
        code: int | None = None,
        cause: Exception | None = None,
    ) -> None:
        super().__init__(f"Execution not found: {execution_id}", code=code, cause=cause, execution_id=execution_id)


class StageError(StabilizeError):
    """Stage-level error.

    Raised for stage-level issues:
    - Stage not found
    - Invalid stage state
    - Stage dependency failure
    """

    code: int = 400

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        cause: Exception | None = None,
        stage_id: str | None = None,
        execution_id: str | None = None,
    ) -> None:
        super().__init__(message, code=code, cause=cause)
        self.stage_id = stage_id
        self.execution_id = execution_id


class MultiInstanceRefusedError(StageError):
    """An instance could not be added to a multi-instance stage.

    Attributes:
        refusal: ``not_multi_instance``, ``not_dynamic``, ``parent_complete``, ``no_builder`` or ``join_started``
        reason: The refusal in words
        instance_type: The stage type the instance would have had, when the stage names one
    """

    def __init__(
        self,
        message: str,
        *,
        refusal: str,
        reason: str = "",
        instance_type: str | None = None,
        stage_id: str | None = None,
        execution_id: str | None = None,
    ) -> None:
        super().__init__(message, stage_id=stage_id, execution_id=execution_id)
        self.refusal = refusal
        self.reason = reason
        self.instance_type = instance_type


class QueueError(StabilizeError):
    """Queue operation error.

    Raised for queue-level issues:
    - Message push failed
    - Message poll failed
    - Queue connection lost
    """

    code: int = 500


class DeadLetterError(QueueError):
    """Dead letter queue error.

    Raised when a message is moved to the DLQ:
    - Max attempts exceeded
    - Permanent error encountered
    """

    code: int = 501
