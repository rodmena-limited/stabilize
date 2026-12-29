"""Message types for the queue-based execution engine.

This module defines all message types used in the pipeline execution queue.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, cast

from pydantic import ValidationError

from stabilize.models.stage import SyntheticStageOwner
from stabilize.models.status import WorkflowStatus
from stabilize.queue.message_base import Message, StageLevel, TaskLevel, WorkflowLevel
from stabilize.queue.message_contract import MessageContractError, _adapter_for

__all__ = [
    "AddMultiInstance",
    "CancelRegion",
    "CancelStage",
    "CancelWorkflow",
    "CompleteStage",
    "CompleteTask",
    "CompleteWorkflow",
    "ContinueParentStage",
    "InvalidStageId",
    "InvalidTaskId",
    "InvalidTaskType",
    "InvalidWorkflowId",
    "JumpToStage",
    "Message",
    "MessageContractError",
    "PauseTask",
    "RestartStage",
    "ResumeStage",
    "RunTask",
    "SignalStage",
    "SkipStage",
    "StageLevel",
    "StartStage",
    "StartTask",
    "StartWaitingWorkflows",
    "StartWorkflow",
    "TaskLevel",
    "WorkflowLevel",
    "create_message_from_dict",
    "get_message_type_name",
]

# ============================================================================
# Execution-level messages
# ============================================================================


@dataclass
class StartWorkflow(WorkflowLevel):
    """Message to start a pipeline execution.

    Triggers the beginning of pipeline execution, starting initial stages.
    """


@dataclass
class CompleteWorkflow(WorkflowLevel):
    """Message to complete a pipeline execution.

    Sent when all stages have completed or execution should be finalized.

    Attributes:
        retry_count: Number of times this message has been re-queued while
                    waiting for stages to complete. Used to prevent infinite loops.
    """

    retry_count: int = 0


@dataclass
class CancelWorkflow(WorkflowLevel):
    """Message to cancel a pipeline execution.

    Marks the execution as canceled and stops all running stages.
    """

    user: str = ""
    reason: str = ""


@dataclass
class StartWaitingWorkflows(Message):
    """Message to start any queued/waiting executions for a pipeline config.

    Sent after an execution completes when concurrent execution limits are enabled.
    """

    pipeline_config_id: str = ""
    purge_queue: bool = False


# ============================================================================
# Stage-level messages
# ============================================================================


@dataclass
class StartStage(StageLevel):
    """Message to start a stage.

    Checks if upstream stages are complete, then plans and starts the stage.

    Attributes:
        triggering_upstream_ref_id: The upstream whose completion pushed this
            message, where one did. MULTI_MERGE (WCP-8) fires once per upstream,
            so it needs to know which token this is; every other join type
            ignores it.
    """

    triggering_upstream_ref_id: str = ""


@dataclass
class CompleteStage(StageLevel):
    """Message to complete a stage.

    Determines stage status, plans after stages, and triggers downstream.
    """


@dataclass
class SkipStage(StageLevel):
    """Message to skip a stage.

    Sets stage status to SKIPPED and triggers downstream stages.

    Attributes:
        pruned: End a stage that has started as well.
        expected_version: The version of the stage row that recovery rebuilt this
            message from; a stage with another version ignores the message.
    """

    pruned: bool = False
    expected_version: int | None = None


@dataclass
class CancelStage(StageLevel):
    """Message to cancel a stage.

    Cancels any running tasks and marks stage as canceled.

    Attributes:
        expected_version: The version of the stage row that recovery rebuilt this
            message from; a stage with another version ignores the message.
    """

    expected_version: int | None = None


@dataclass
class RestartStage(StageLevel):
    """Message to restart a stage.

    Resets stage status and re-executes from the beginning.
    """


@dataclass
class ResumeStage(StageLevel):
    """Message to resume a paused stage.

    Continues execution from where it was paused.

    Attributes:
        lift_pause: Return a PAUSED workflow to RUNNING as well. With False the
            stage stays PAUSED while its workflow is.
        expected_version: The version of the stage row that recovery rebuilt this
            message from; a stage with another version ignores the message.
    """

    lift_pause: bool = True
    expected_version: int | None = None


@dataclass
class ContinueParentStage(StageLevel):
    """Message to continue parent stage after synthetic stage completes.

    Sent when a synthetic stage completes to notify its parent.
    """

    phase: SyntheticStageOwner = SyntheticStageOwner.STAGE_AFTER


@dataclass
class JumpToStage(StageLevel):
    """Message to jump to a different stage (dynamic routing).

    Resets the target stage to NOT_STARTED and starts it with merged context.
    Used by TaskResult.jump_to() for dynamic flow control.

    Attributes:
        target_stage_ref_id: The ref_id of the stage to jump to
        jump_context: Context to merge into target stage
        jump_outputs: Outputs to make available to target stage
        expected_version: The version of the row of the jumping stage that recovery
            rebuilt this message from; a stage with another version ignores it.
    """

    target_stage_ref_id: str = ""
    jump_context: dict[str, Any] = field(default_factory=dict)
    jump_outputs: dict[str, Any] = field(default_factory=dict)
    expected_version: int | None = None


@dataclass
class SignalStage(StageLevel):
    """Message to signal a suspended stage (WCP-23, WCP-24).

    For transient triggers (WCP-23), the signal is discarded if the stage
    is not currently SUSPENDED. For persistent triggers (WCP-24), the
    signal is buffered if the stage is not ready.

    Attributes:
        signal_name: Name/type of the signal
        signal_data: Payload data carried by the signal
        persistent: If True, buffer signal when stage not ready (WCP-24)
        user: Who sent the signal, recorded as the event actor. Carried on the
            message rather than in signal_data, which tasks expose verbatim in
            their outputs.
    """

    signal_name: str = ""
    signal_data: dict[str, Any] = field(default_factory=dict)
    persistent: bool = False
    user: str = ""
    signal_row_id: int | None = None


@dataclass
class CancelRegion(WorkflowLevel):
    """Message to cancel all stages in a named region (WCP-25).

    Finds all stages with matching cancel_region and pushes
    CancelStage for each active one.

    Attributes:
        region: The cancel region name to target
    """

    region: str = ""


@dataclass
class AddMultiInstance(StageLevel):
    """Message to add a new instance to a running multi-instance activity (WCP-15).

    Creates a new parallel instance for an MI stage that allows dynamic additions.

    Attributes:
        instance_context: Context for the new instance
    """

    instance_context: dict[str, Any] = field(default_factory=dict)


# ============================================================================
# Task-level messages
# ============================================================================


@dataclass
class StartTask(TaskLevel):
    """Message to start a task.

    Sets task status to RUNNING and triggers RunTask.
    """


@dataclass
class RunTask(TaskLevel):
    """Message to execute a task.

    Runs the task implementation and handles the result.
    """

    task_type: str = ""


@dataclass
class CompleteTask(TaskLevel):
    """Message to complete a task.

    Updates task status and triggers next task or stage completion.
    """

    status: WorkflowStatus = WorkflowStatus.SUCCEEDED
    original_status: WorkflowStatus | None = None
    task_start_time: int | None = None


@dataclass
class PauseTask(TaskLevel):
    """Message to pause a task.

    Used when execution is paused - task will resume when execution resumes.
    """


# ============================================================================
# Error messages
# ============================================================================


@dataclass
class InvalidWorkflowId(WorkflowLevel):
    """Message indicating an invalid execution ID was referenced.

    Logged and dropped - no further processing.
    """


@dataclass
class InvalidStageId(StageLevel):
    """Message indicating an invalid stage ID was referenced.

    Logged and dropped - no further processing.
    """


@dataclass
class InvalidTaskId(TaskLevel):
    """Message indicating an invalid task ID was referenced.

    Logged and dropped - no further processing.
    """


@dataclass
class InvalidTaskType(TaskLevel):
    """Message indicating an unknown task type was referenced.

    Logged and dropped - no further processing.
    """

    task_type_name: str = ""


# ============================================================================
# Message Registry
# ============================================================================


# Map of message type names to classes for deserialization
MESSAGE_TYPES: dict[str, type[Message]] = {
    "StartWorkflow": StartWorkflow,
    "CompleteWorkflow": CompleteWorkflow,
    "CancelWorkflow": CancelWorkflow,
    "StartWaitingWorkflows": StartWaitingWorkflows,
    "StartStage": StartStage,
    "CompleteStage": CompleteStage,
    "SkipStage": SkipStage,
    "CancelStage": CancelStage,
    "RestartStage": RestartStage,
    "ResumeStage": ResumeStage,
    "ContinueParentStage": ContinueParentStage,
    "JumpToStage": JumpToStage,
    "SignalStage": SignalStage,
    "CancelRegion": CancelRegion,
    "AddMultiInstance": AddMultiInstance,
    "StartTask": StartTask,
    "RunTask": RunTask,
    "CompleteTask": CompleteTask,
    "PauseTask": PauseTask,
    "InvalidWorkflowId": InvalidWorkflowId,
    "InvalidStageId": InvalidStageId,
    "InvalidTaskId": InvalidTaskId,
    "InvalidTaskType": InvalidTaskType,
}


def get_message_type_name(message: Message) -> str:
    """Get the type name for a message."""
    return message.__class__.__name__


def _validated(message_class: type[Message], data: dict[str, Any], type_name: str) -> Message:
    adapter = _adapter_for(message_class)
    try:
        return cast("Message", adapter.validate_python(data))
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in err['loc']) or '<message>'}: {err['msg']}" for err in exc.errors()[:4]
        )
        raise MessageContractError(f"{type_name} failed its field contract: {problems}") from None


def create_message_from_dict(type_name: str, data: dict[str, Any]) -> Message:
    """Create a message from a dictionary representation.

    Args:
        type_name: The message type name
        data: Dictionary of message fields

    Returns:
        A Message instance

    Raises:
        ValueError: If type_name is unknown
        MessageContractError: If a field does not match its declared type
    """
    if type_name not in MESSAGE_TYPES:
        raise ValueError(f"Unknown message type: {type_name}")

    message_class = MESSAGE_TYPES[type_name]
    return _validated(message_class, data, type_name)
