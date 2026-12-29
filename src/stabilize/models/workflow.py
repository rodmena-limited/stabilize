"""Workflow model.

A pipeline execution represents a running instance of a pipeline, containing
all stages and their runtime state. The execution tracks:
- Overall status
- All stages (including synthetic stages)
- Trigger information
- Timing data
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any

from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution


def _generate_execution_id() -> str:
    """Generate a unique execution ID using ULID."""
    from ulid import ULID

    return str(ULID())


class WorkflowType(Enum):
    """Type of execution.

    PIPELINE: A full pipeline execution
    ORCHESTRATION: An ad-hoc orchestration (single stage)
    """

    PIPELINE = "PIPELINE"
    ORCHESTRATION = "ORCHESTRATION"


@dataclass
class Trigger:
    """Trigger information for a pipeline execution.

    Contains details about what triggered the pipeline (manual, webhook, cron, etc.)
    and any parameters passed to the execution.
    """

    type: str = "manual"
    user: str = "anonymous"
    parameters: dict[str, Any] = field(default_factory=dict)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert trigger to dictionary for storage."""
        return {
            "type": self.type,
            "user": self.user,
            "parameters": self.parameters,
            "artifacts": self.artifacts,
            "payload": self.payload,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Trigger:
        """Create trigger from dictionary."""
        return cls(
            type=data.get("type", "manual"),
            user=data.get("user", "anonymous"),
            parameters=data.get("parameters", {}),
            artifacts=data.get("artifacts", []),
            payload=data.get("payload", {}),
        )


@dataclass
class PausedDetails:
    """Details about a paused execution."""

    paused_by: str = ""
    pause_time: int | None = None
    resume_time: int | None = None
    paused_ms: int = 0

    @property
    def is_paused(self) -> bool:
        """Check if currently paused."""
        return self.pause_time is not None and self.resume_time is None


def validate_stages(stages: list[StageExecution]) -> None:
    """Refuse stages that could never run as declared, before anything is stored.

    An output reducer that this process does not know gets a warning, because the worker may register it.

    A cycle or a typo'd requisite ref discovered at run time surfaces as
    "Exceeded max retries waiting for upstream stages", indistinguishable from
    legitimate contention.
    """
    from stabilize.dag.concurrency import validate_concurrency_groups
    from stabilize.dag.deferred_choice import validate_deferred_choice_groups
    from stabilize.dag.milestone import validate_milestones
    from stabilize.dag.topological import validate_stage_graph
    from stabilize.reducers import warn_of_unknown_reducers

    validate_stage_graph(stages)
    validate_deferred_choice_groups(stages)
    validate_concurrency_groups(stages)
    validate_milestones(stages)
    warn_of_unknown_reducers(stages)


@dataclass
class Workflow:
    """Represents a pipeline execution.

    This is the top-level container for all execution state. It holds all stages
    and tracks the overall execution status.

    Attributes:
        id: Unique identifier (ULID)
        type: PIPELINE or ORCHESTRATION
        application: Application name this pipeline belongs to
        name: Pipeline name
        status: Current execution status
        stages: All stages in this execution (including synthetic)
        trigger: Trigger information
        start_time: Epoch milliseconds when execution started
        end_time: Epoch milliseconds when execution completed
        start_time_expiry: If not started by this time, cancel
        is_canceled: Whether execution has been canceled
        canceled_by: User who canceled the execution
        cancellation_reason: Reason for cancellation
        paused: Pause details if execution is paused
        pipeline_config_id: ID of the pipeline configuration
        is_limit_concurrent: Whether to limit concurrent executions
        max_concurrent_executions: Max concurrent executions allowed
        keep_waiting_pipelines: Keep queued pipelines on cancel
        origin: Origin of the execution (e.g., "api", "deck")
    """

    id: str = field(default_factory=_generate_execution_id)
    type: WorkflowType = WorkflowType.PIPELINE
    application: str = ""
    name: str = ""
    status: WorkflowStatus = WorkflowStatus.NOT_STARTED
    stages: list[StageExecution] = field(default_factory=list)
    context: dict[str, Any] = field(default_factory=dict)  # Execution-level context
    trigger: Trigger = field(default_factory=Trigger)
    start_time: int | None = None
    end_time: int | None = None
    start_time_expiry: int | None = None
    is_canceled: bool = False
    canceled_by: str | None = None
    cancellation_reason: str | None = None
    paused: PausedDetails | None = None
    pipeline_config_id: str | None = None
    is_limit_concurrent: bool = False
    max_concurrent_executions: int = 0
    keep_waiting_pipelines: bool = False
    origin: str = "unknown"
    config_version: str | None = None
    pipeline_config_version: str | None = None
    pipeline_config_sha256: str | None = None
    pipeline_config_hash_alg: str | None = None
    created_at_ms: int | None = None
    stabilize_updated_at: int | None = None
    queue_table: str | None = None  # Fingerprint of config used at workflow start
    tenant: str = ""

    def __post_init__(self) -> None:
        """Set execution reference on all stages after construction."""
        for stage in self.stages:
            stage.execution = self

    def add_stage(self, stage: StageExecution) -> None:
        """Add a stage to this execution."""
        stage.execution = self
        self.stages.append(stage)

    def remove_stage(self, stage_id: str) -> None:
        """Remove a stage from this execution."""
        self.stages = [s for s in self.stages if s.id != stage_id]

    def cleanup(self) -> None:
        """Explicitly break circular references."""
        for stage in self.stages:
            stage.cleanup()
        self.stages.clear()

    def stage_by_id(self, stage_id: str) -> StageExecution:
        """Get a stage by its ID.

        Raises:
            ValueError: If stage not found
        """
        for stage in self.stages:
            if stage.id == stage_id:
                return stage
        raise ValueError(f"Stage {stage_id} not found")

    def stage_by_ref_id(self, ref_id: str) -> StageExecution | None:
        """Get a stage by its reference ID."""
        for stage in self.stages:
            if stage.ref_id == ref_id:
                return stage
        return None

    # ========== Stage Queries ==========

    def initial_stages(self) -> list[StageExecution]:
        """Get all initial stages (no dependencies, not synthetic).

        These are the stages that can start immediately when execution begins.
        """
        return [stage for stage in self.stages if stage.is_initial() and not stage.is_synthetic()]

    def top_level_stages(self) -> list[StageExecution]:
        """Get all top-level stages (not synthetic)."""
        return [stage for stage in self.stages if not stage.is_synthetic()]

    # ========== Context Aggregation ==========

    def get_context(self) -> dict[str, Any]:
        """Get aggregated context from all stages.

        Returns merged outputs from all stages in topological order.
        Collections are concatenated, latest value wins for non-collections.
        """
        from stabilize.dag.topological import topological_sort

        result: dict[str, Any] = {}
        # Use a set for O(1) membership checking when concatenating lists
        seen_items: dict[str, set[Any]] = {}

        for stage in topological_sort(self.stages):
            for key, value in stage.outputs.items():
                if key in result and isinstance(result[key], list) and isinstance(value, list):
                    # Concatenate lists, avoiding duplicates using set for O(1) lookup
                    existing = result[key]
                    if key not in seen_items:
                        # Initialize seen set with existing items
                        # Only hashable items can be tracked this way
                        try:
                            seen_items[key] = set(existing)
                        except TypeError:
                            # Items are not hashable, fall back to O(n) check
                            for item in value:
                                if item not in existing:
                                    existing.append(item)
                            continue

                    seen = seen_items[key]
                    for item in value:
                        try:
                            if item not in seen:
                                seen.add(item)
                                existing.append(item)
                        except TypeError:
                            # Item is not hashable, fall back to O(n) check
                            if item not in existing:
                                existing.append(item)
                else:
                    result[key] = list(value) if isinstance(value, list) else value

        return result

    # ========== Status Methods ==========

    def update_status(self, status: WorkflowStatus) -> None:
        """Update the execution status."""
        self.status = status

    def cancel(self, user: str, reason: str) -> None:
        """Mark this execution as canceled."""
        self.is_canceled = True
        self.canceled_by = user
        self.cancellation_reason = reason

    def pause(self, user: str) -> None:
        """Pause this execution."""
        import time

        self.paused = PausedDetails(
            paused_by=user,
            pause_time=int(time.time() * 1000),
        )
        self.status = WorkflowStatus.PAUSED

    def resume(self) -> None:
        """Resume this execution."""
        import time

        if self.paused and self.paused.pause_time:
            self.paused.resume_time = int(time.time() * 1000)
            self.paused.paused_ms = self.paused.resume_time - self.paused.pause_time
        self.status = WorkflowStatus.RUNNING

    def paused_duration_relative_to(self, instant_ms: int) -> int:
        """Get paused duration relative to a given instant.

        Returns 0 if not paused or pause was before the instant.
        """
        if self.paused and self.paused.pause_time and self.paused.pause_time > instant_ms:
            return self.paused.paused_ms
        return 0

    # ========== Factory Methods ==========

    @classmethod
    def create(
        cls,
        application: str,
        name: str,
        stages: list[StageExecution],
        trigger: Trigger | None = None,
        pipeline_config_id: str | None = None,
        context: dict[str, Any] | None = None,
        pipeline_config: dict[str, Any] | None = None,
        pipeline_config_version: str | None = None,
    ) -> Workflow:
        """Factory method to create a new pipeline execution.

        Args:
            application: Application name
            name: Pipeline name
            stages: List of stages
            trigger: Optional trigger info
            pipeline_config_id: Optional config ID
            context: Optional execution-level context (for jump tracking, etc.)
            pipeline_config: The definition this run was built from; its canonical hash is recorded
            pipeline_config_version: The definition's version label (defaults to pipeline_config["version"])

        Returns:
            A new Workflow instance
        """
        validate_stages(stages)

        execution = cls(
            application=application,
            name=name,
            stages=stages,
            context=context or {},
            trigger=trigger or Trigger(),
            pipeline_config_id=pipeline_config_id,
        )
        execution.record_definition(pipeline_config, pipeline_config_version)
        return execution

    def record_definition(self, pipeline_config: dict[str, Any] | None, version: str | None = None) -> None:
        """Record the definition's version label and canonical hash; an unhashable definition keeps None."""
        from stabilize.definition_hash import HASH_ALGORITHM, definition_hash

        label = version if version is not None else (pipeline_config or {}).get("version")
        if label is not None:
            self.pipeline_config_version = str(label)[:64]
        if pipeline_config is not None:
            self.pipeline_config_sha256, self.pipeline_config_hash_alg = definition_hash(pipeline_config)
        elif self.pipeline_config_hash_alg is None and label is not None:
            self.pipeline_config_hash_alg = HASH_ALGORITHM

    @classmethod
    def create_orchestration(
        cls,
        application: str,
        name: str,
        stages: list[StageExecution],
    ) -> Workflow:
        """Factory method to create an orchestration (ad-hoc execution).

        Args:
            application: Application name
            name: Orchestration name
            stages: List of stages

        Returns:
            A new Workflow with type ORCHESTRATION
        """
        validate_stages(stages)
        return cls(
            type=WorkflowType.ORCHESTRATION,
            application=application,
            name=name,
            stages=stages,
        )
