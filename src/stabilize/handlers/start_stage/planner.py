"""Stage planning methods for StartStageHandler.

Builds tasks and before-stages for a stage that is ready to run.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.branch_values import Branches
from stabilize.dag.graph import StageGraphBuilder
from stabilize.models.stage.engine_keys import HYDRATED_KEYS
from stabilize.models.stage.planned_digests import PLANNED_DIGESTS, planned_digests
from stabilize.reducers import apply_output_reducers
from stabilize.stages.builder import (
    get_default_factory,
    report_empty_unregistered_stage,
)

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.stages.builder import StageDefinitionBuilder

DECLARED_VALUES = "_declared_values"
BEFORE_PLANNED = "_before_planned"


class StartStagePlannerMixin:
    """Mixin providing stage-planning methods used by StartStageHandler."""

    repository: WorkflowStore

    def _hydrated_context(self, stage: StageExecution) -> dict[str, Any]:
        """The context the stage's tasks receive: the ancestors' merged outputs under the stage's own values.

        A key with a reducer holds the reduced values of the branches. The stage's own value for it applies when
        no branch gave one.

        A value that an earlier plan copied from an ancestor gives way to what the ancestors supply now. If
        they supply none, the value the stage declared applies, or the key is left out.
        """
        reducers = stage.output_reducers or stage.context.get("_output_reducers") or {}
        reduced: dict[str, Any] = {}
        if reducers:
            branches = Branches(stage, self.repository.retrieve(stage.execution.id).stages)
            for key, reducer in reducers.items():
                reduced.update(apply_output_reducers({key: reducer}, branches.values(key)))
            ancestor_outputs = {**branches.merged(without=reducers.keys()), **reduced}
        else:
            ancestor_outputs = self.repository.get_merged_ancestor_outputs(stage.execution.id, stage.ref_id)

        ancestor_keys = set(ancestor_outputs)
        previously_hydrated = set(stage.context.get(HYDRATED_KEYS) or ())
        declared: dict[str, Any] = dict(stage.context.get(DECLARED_VALUES) or {})

        merged = ancestor_outputs
        for key, held in stage.context.items():
            if key in (HYDRATED_KEYS, DECLARED_VALUES, PLANNED_DIGESTS):
                continue
            if key in reduced:
                if key not in previously_hydrated:
                    declared[key] = held
                continue
            if key in previously_hydrated and (key in ancestor_keys or key not in declared):
                continue
            value = declared[key] if key in previously_hydrated else held
            if key in ancestor_keys:
                declared[key] = value
            if key in merged and isinstance(merged[key], list) and isinstance(value, list):
                # Concatenate lists, avoiding duplicates
                existing = merged[key]
                for item in value:
                    if item not in existing:
                        existing.append(item)
            else:
                merged[key] = value

        if ancestor_keys:
            merged[HYDRATED_KEYS] = sorted(ancestor_keys)
            merged[DECLARED_VALUES] = declared
            merged[PLANNED_DIGESTS] = planned_digests(merged, ancestor_keys)

        return merged

    def _plan_stage(self, stage: StageExecution) -> list[StageExecution]:
        """Plan the stage - build tasks and before stages."""
        stage.context = self._hydrated_context(stage)

        # Get builder
        builder = get_default_factory().get(stage.type)

        # Build tasks if none exist
        if not stage.tasks:
            stage.tasks = builder.build_tasks(stage)
            if not stage.tasks and not get_default_factory().has(stage.type):
                report_empty_unregistered_stage(stage)

        # Set task-stage back-references and mark first/last tasks
        if stage.tasks:
            for task in stage.tasks:
                task._stage = stage
            stage.tasks[0].stage_start = True
            stage.tasks[-1].stage_end = True

        planned = [] if stage.context.get(BEFORE_PLANNED) else self._plan_before_stages(stage, builder)

        # Add context flags
        builder.add_context_flags(stage)
        return planned

    def _plan_before_stages(self, stage: StageExecution, builder: StageDefinitionBuilder) -> list[StageExecution]:
        """Plan the before-stages once; a stage that is entered again runs the ones it has."""
        graph = StageGraphBuilder.before_stages(stage)
        builder.before_stages(stage, graph)

        planned = list(graph.build())
        if planned:
            stage.context[BEFORE_PLANNED] = True
        present = {child.ref_id for child in stage.before_stages()}
        planned = [child for child in planned if child.ref_id not in present]
        for child in planned:
            child.execution = stage.execution
        return planned
