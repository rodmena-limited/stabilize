"""Adding an instance to a dynamic multi-instance stage at run time (WCP-15)."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from stabilize.errors import ConcurrencyError, MultiInstanceRefusedError, StageError
from stabilize.models.stage import StageExecution
from stabilize.models.status import WorkflowStatus
from stabilize.persistence.store.stage_criteria import StageCriteria
from stabilize.queue.messages import StartStage

if TYPE_CHECKING:
    from stabilize.persistence.store import WorkflowStore
    from stabilize.persistence.store.transaction import StoreTransaction
    from stabilize.queue import Queue

DYNAMIC = "_mi_dynamic"
REFUSED = "_mi_dynamic_refused"
INSTANCE_COUNT = "_mi_instance_count"
PARENT_REF = "_mi_parent_ref_id"
INSTANCE_INDEX = "_mi_instance_index"

NOT_MULTI_INSTANCE = "not_multi_instance"
NOT_DYNAMIC = "not_dynamic"
PARENT_COMPLETE = "parent_complete"
NO_BUILDER = "no_builder"
JOIN_STARTED = "join_started"


def join_ref_id(parent_ref_id: str) -> str:
    return f"{parent_ref_id}_mi_join"


def instance_type_of(stage: StageExecution) -> str:
    config = stage.mi_config
    return (config.instance_type if config is not None else "") or stage.type


def refusal_for(stage: StageExecution) -> MultiInstanceRefusedError | None:
    """The reason *stage* cannot take another instance now, or None when it can."""
    from stabilize.stages.builder import get_default_factory

    config = stage.mi_config
    if config is None:
        return _refused(stage, NOT_MULTI_INSTANCE, "the stage has no multi-instance configuration", None)
    instance_type = instance_type_of(stage)
    if not config.allow_dynamic:
        return _refused(stage, NOT_DYNAMIC, "the stage does not take instances at run time", instance_type)
    if stage.status.is_complete:
        reason = f"the stage is {stage.status.name}; instances are accepted until it completes"
        return _refused(stage, PARENT_COMPLETE, reason, instance_type)
    if not get_default_factory().has(instance_type):
        return _refused(stage, NO_BUILDER, "no StageDefinitionBuilder registered for the instance type", instance_type)
    return None


def _refused(stage: StageExecution, refusal: str, reason: str, instance_type: str | None) -> MultiInstanceRefusedError:
    return MultiInstanceRefusedError(
        f"instance refused for stage {stage.ref_id!r} ({refusal}): {reason}",
        refusal=refusal,
        reason=reason,
        instance_type=instance_type,
        stage_id=stage.id,
        execution_id=stage.execution.id if stage.has_execution() else None,
    )


def refusal_record(refused: MultiInstanceRefusedError) -> dict[str, Any]:
    return {"refusal": refused.refusal, "reason": refused.reason, "instance_type": refused.instance_type}


def join_of(repository: WorkflowStore, stage: StageExecution) -> StageExecution | None:
    """The join that synchronises the instances of *stage*, or None when the workflow holds none."""
    config = stage.mi_config
    if config is None or not config.sync_on_complete:
        return None
    ref_id = join_ref_id(stage.ref_id)
    try:
        found = repository.retrieve_stages(
            StageCriteria(execution_id=stage.execution.id, ref_ids={ref_id}, page_size=1)
        )
    except NotImplementedError:
        found = [s for s in repository.get_downstream_stages(stage.execution.id, stage.ref_id) if s.ref_id == ref_id]
    return found[0] if found else None


def admit(
    repository: WorkflowStore, stage: StageExecution
) -> tuple[MultiInstanceRefusedError | None, StageExecution | None]:
    """Whether *stage* can take an instance now: the refusal, or None with the join the instance must enter."""
    refused = refusal_for(stage)
    if refused is not None:
        return refused, None
    join = join_of(repository, stage)
    if join is not None and join.status != WorkflowStatus.NOT_STARTED:
        reason = f"the join {join.ref_id!r} is {join.status.name}; it can no longer wait for another instance"
        return _refused(stage, JOIN_STARTED, reason, instance_type_of(stage)), None
    return None, join


def add_instance_in(
    txn: StoreTransaction,
    stage: StageExecution,
    join: StageExecution | None,
    instance_context: dict[str, Any],
) -> StageExecution:
    """Store a new instance of *stage*, require it in *join* and queue its start, inside *txn*."""
    count = int(stage.context.get(INSTANCE_COUNT, 0)) + 1
    context = dict(instance_context)
    context[PARENT_REF] = stage.ref_id
    context[INSTANCE_INDEX] = count
    context[DYNAMIC] = True
    instance = StageExecution.create(
        type=instance_type_of(stage),
        name=f"{stage.name} [instance {count}]",
        ref_id=f"{stage.ref_id}_instance_{count}",
        context=context,
        requisite_stage_ref_ids={stage.ref_id},
    )
    execution = stage.execution
    instance.execution = execution
    stage.context[INSTANCE_COUNT] = count
    txn.store_stage(stage)
    txn.store_stage(instance)
    if join is not None:
        join.requisite_stage_ref_ids = {*join.requisite_stage_ref_ids, instance.ref_id}
        txn.store_stage(join)
    txn.push_message(
        StartStage(
            execution_type=execution.type.value,
            execution_id=execution.id,
            stage_id=instance.id,
        )
    )
    execution.stages.append(instance)
    return instance


ADD_ATTEMPTS = 20


def add_instance(
    repository: WorkflowStore,
    queue: Queue,
    execution_id: str,
    stage_id: str,
    instance_context: dict[str, Any],
) -> StageExecution:
    """Add an instance in the caller's thread; the instance is committed when this returns.

    Raises:
        MultiInstanceRefusedError: The stage cannot take an instance
        StageError: The stage does not belong to *execution_id*
        ConcurrencyError: The stage kept changing for ADD_ATTEMPTS attempts
    """
    conflict: ConcurrencyError | None = None
    for attempt in range(ADD_ATTEMPTS):
        stage = repository.retrieve_stage(stage_id)
        owner = stage.execution.id if stage.has_execution() else None
        if owner != execution_id:
            raise StageError(
                f"stage {stage_id} belongs to workflow {owner or '<none>'}, not {execution_id}",
                stage_id=stage_id,
                execution_id=execution_id,
            )
        refused, join = admit(repository, stage)
        if refused is not None:
            raise refused
        try:
            with repository.transaction(queue) as txn:
                return add_instance_in(txn, stage, join, instance_context)
        except ConcurrencyError as error:
            conflict = error
            time.sleep(min(0.005 * (attempt + 1), 0.1))
    if conflict is None:
        raise RuntimeError("add_instance made no attempt")
    raise conflict
