"""Reads for one decision of a handler, and the statuses their backends decide by.

``retrieve_to_complete`` and ``retrieve_to_start`` return None when the statuses alone show that the
handler has to wait for another message. The defaults load everything and leave the decision to the
handler, so a store that does not override them behaves as before.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

from stabilize.models.status import ACTIVE_STATUSES, COMPLETED_STATUSES, HALT_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable

    from stabilize.models.stage import StageExecution
    from stabilize.models.workflow import Workflow

SharedKey = Literal["mutex_key", "deferred_choice_group"]
SHARED_KEYS: tuple[SharedKey, ...] = ("mutex_key", "deferred_choice_group")


def _names(statuses: Iterable[WorkflowStatus]) -> tuple[str, ...]:
    return tuple(sorted(status.name for status in statuses))


COMPLETE = _names(COMPLETED_STATUSES)
HALTED = _names(HALT_STATUSES)
WAITED_FOR = _names(ACTIVE_STATUSES)
STILL_ACTIVE = _names(
    (WorkflowStatus.RUNNING, WorkflowStatus.PAUSED, WorkflowStatus.SUSPENDED, WorkflowStatus.BUFFERED)
)
READINESS_MARKERS = ("_concurrency_waiting_since", "_jump_bypass", "_mi_dynamic", "_pruned_from")


class DecisionDefaults:
    """The defaults of the decision reads, on top of ``retrieve`` and ``retrieve_stage``."""

    if TYPE_CHECKING:

        def retrieve(self, execution_id: str) -> Workflow: ...

        def retrieve_stage(self, stage_id: str) -> StageExecution: ...

    def retrieve_to_complete(self, execution_id: str) -> Workflow | None:
        """The workflow, or None while CompleteWorkflow has nothing to do for it.

        That is the case for a workflow that is complete or paused, and for one with a top-level
        stage in progress and no halted one.

        Raises:
            WorkflowNotFoundError: If not found
        """
        return self.retrieve(execution_id)

    def retrieve_to_start(self, stage_id: str, execution_id: str) -> StageExecution | None:
        """The stage with its upstream stages, or None while an AND join waits for an active upstream.

        A top-level stage is returned all the same when a top-level stage has halted and none of its
        upstream stages is in progress, because the ones it waits for may then never start.
        A stage whose start was already planned may come without its upstream stages.

        Raises:
            ValueError: If stage not found
        """
        return self.retrieve_stage(stage_id)

    def retrieve_sharing(
        self, execution_id: str, key: SharedKey, value: str, statuses: Iterable[WorkflowStatus]
    ) -> list[StageExecution]:
        """The stages of the workflow with this mutex key or deferred choice group, in one of *statuses*.

        They may come without their tasks and without their workflow.
        """
        wanted = frozenset(statuses)
        found: list[Any] = self.retrieve(execution_id).stages
        return [stage for stage in found if getattr(stage, key) == value and stage.status in wanted]
