"""The instances of a multi-instance stage whose number is known only when the stage completes (WCP-14)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.concurrency import KEY, LIMIT, instance_group
from stabilize.models.stage import JoinType, StageExecution
from stabilize.models.status import WorkflowStatus
from stabilize.queue.messages import StartStage
from stabilize.stages.dynamic_instance import (
    DYNAMIC,
    INSTANCE_COUNT,
    INSTANCE_INDEX,
    PARENT_REF,
    instance_type_of,
    join_ref_id,
)

if TYPE_CHECKING:
    from stabilize.models.multi_instance import MultiInstanceConfig
    from stabilize.persistence.store.transaction import StoreTransaction

MAX_INSTANCES = 10_000


def counts_when_complete(stage: StageExecution) -> bool:
    """Whether the instances of *stage* are created when it completes."""
    config = stage.mi_config
    if config is None or config.allow_dynamic or config.count:
        return False
    return bool(config.count_from_context or config.collection_from_context)


def _held(stage: StageExecution, key: str) -> Any:
    for values in (stage.outputs, stage.context):
        if key in values:
            return values[key]
    raise ValueError(
        f"multi-instance stage {stage.ref_id!r} completed without {key!r}: neither its outputs nor its context "
        "have the key, and the number of instances is not known"
    )


def _instance_contexts(stage: StageExecution, config: MultiInstanceConfig) -> list[dict[str, Any]]:
    """The context of each instance that *stage* asks for."""
    if config.collection_from_context:
        key = config.collection_from_context
        items = _held(stage, key)
        if not isinstance(items, list):
            raise ValueError(f"multi-instance stage {stage.ref_id!r}: {key!r} is {type(items).__name__}, not a list")
        count = len(items)
        contexts = [{config.item_context_key: item} for item in items]
    else:
        key = config.count_from_context
        count = _held(stage, key)
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError(f"multi-instance stage {stage.ref_id!r}: {key!r} is {count!r}, not a number of instances")
        contexts = [{} for _ in range(min(count, MAX_INSTANCES))]
    if count > MAX_INSTANCES:
        raise ValueError(
            f"multi-instance stage {stage.ref_id!r}: {key!r} asks for {count} instances, more than {MAX_INSTANCES}"
        )
    return contexts


def _instance(stage: StageExecution, config: MultiInstanceConfig, index: int, given: dict[str, Any]) -> StageExecution:
    context: dict[str, Any] = {**given, PARENT_REF: stage.ref_id, INSTANCE_INDEX: index, DYNAMIC: True}
    if config.max_concurrency > 0:
        context[KEY] = instance_group(stage.ref_id)
        context[LIMIT] = config.max_concurrency
    instance = StageExecution.create(
        type=instance_type_of(stage),
        name=f"{config.instance_name_prefix or stage.name} [{index}]",
        ref_id=f"{stage.ref_id}_instance_{index}",
        context=context,
        requisite_stage_ref_ids={stage.ref_id},
    )
    instance.execution = stage.execution
    return instance


def add_counted_instances(
    txn: StoreTransaction, stage: StageExecution, behind: list[StageExecution]
) -> StageExecution | None:
    """Store and start the instances of *stage*, which has completed; the join that waits for them, once stored.

    *behind* are the stages that require *stage*. A restarted stage whose instances are still among them gets no
    second set. The caller stores *stage* after this, because the count is kept in its context.

    Raises:
        ValueError: the stage has no usable number of instances, or no builder is registered for them
    """
    from stabilize.stages.multi_instance_builder import require_instance_builder

    config = stage.mi_config
    if config is None or not counts_when_complete(stage):
        return None
    if stage.status not in (WorkflowStatus.SUCCEEDED, WorkflowStatus.FAILED_CONTINUE):
        return None
    if any(one.context.get(PARENT_REF) == stage.ref_id for one in behind):
        return None
    contexts = _instance_contexts(stage, config)
    if contexts:
        require_instance_builder(instance_type_of(stage), stage.ref_id)
    first = int(stage.context.get(INSTANCE_COUNT, 0))
    instances = [_instance(stage, config, index, given) for index, given in enumerate(contexts, first)]
    stage.context[INSTANCE_COUNT] = first + len(instances)
    execution = stage.execution
    for instance in instances:
        txn.store_stage(instance)
        txn.push_message(
            StartStage(execution_type=execution.type.value, execution_id=execution.id, stage_id=instance.id)
        )
    join = next((one for one in behind if one.ref_id == join_ref_id(stage.ref_id)), None)
    if join is None or not config.sync_on_complete or join.status != WorkflowStatus.NOT_STARTED:
        return None
    quorum = config.join_threshold if instances else 0
    join.requisite_stage_ref_ids = {*join.requisite_stage_ref_ids, *(one.ref_id for one in instances)}
    join.join_type = JoinType.N_OF_M if quorum else JoinType.AND
    join.join_threshold = quorum + 1 if quorum else 0
    txn.store_stage(join)
    return join
