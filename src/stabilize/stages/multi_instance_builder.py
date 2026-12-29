"""Multi-instance stage builder.

Provides builder methods for creating multi-instance stage patterns:
- WCP-12: Multiple Instances without Synchronization
- WCP-13: Multiple Instances with a priori Design-Time Knowledge
- WCP-14: Multiple Instances with a priori Run-Time Knowledge
- WCP-15: Multiple Instances without a priori Run-Time Knowledge

Usage:
    from stabilize.stages.multi_instance_builder import MultiInstanceBuilder

    # WCP-13: 6 reviewers, wait for all
    stages = MultiInstanceBuilder.create_fixed(
        parent_stage=stage,
        count=6,
        instance_type="review",
        instance_name_prefix="Review",
    )

    # WCP-14: the number is what the stage has under this key when it completes
    stages = MultiInstanceBuilder.create_from_context(
        parent_stage=stage,
        count_key="num_reviewers",
        instance_type="review",
        instance_name_prefix="Review",
    )
"""

from __future__ import annotations

from typing import Any

from stabilize.dag.concurrency import KEY, LIMIT, instance_group, require_max_concurrency
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.stage import JoinType, StageExecution


class MultiInstanceBuilder:
    """Builder for multi-instance stage patterns."""

    @staticmethod
    def create_fixed(
        parent_stage: StageExecution,
        count: int,
        instance_type: str = "",
        instance_name_prefix: str = "Instance",
        sync_on_complete: bool = True,
        join_threshold: int = 0,
        cancel_remaining: bool = False,
        instance_contexts: list[dict[str, Any]] | None = None,
        max_concurrency: int = 0,
    ) -> list[StageExecution]:
        """Create N fixed instances with optional synchronization (WCP-12/13).

        Args:
            parent_stage: The MI parent stage
            count: Number of instances to create
            instance_type: Type for instance stages (defaults to parent type)
            instance_name_prefix: Prefix for instance stage names
            sync_on_complete: Whether to synchronize (WCP-12=False, WCP-13=True)
            join_threshold: N-of-M threshold (0 = all must complete)
            cancel_remaining: Deprecated and refused; True raises NotImplementedError. Removed in 2.0.
            instance_contexts: Per-instance context overrides
            max_concurrency: How many instances hold a slot at once (0 = no limit)

        Returns:
            List of created stages (instances + optional join stage)
        """
        require_max_concurrency(max_concurrency)
        if cancel_remaining:
            raise NotImplementedError(
                "cancel_remaining is not implemented and cannot be honoured by this "
                "engine: there is no cancellation channel into a running task. Without "
                "max_concurrency every instance is dispatched when the parent completes, "
                "so the remaining instances are RUNNING when an N-of-M threshold is reached "
                "(measured at count=5 and count=20). With max_concurrency the instances "
                "holding a slot are RUNNING and only those still waiting for one could be "
                "stopped. Remove the argument, or track stabilize issue 35."
            )

        if not instance_type:
            instance_type = parent_stage.type

        stages: list[StageExecution] = []

        # Set MI config on parent
        parent_stage.mi_config = MultiInstanceConfig(
            count=count,
            sync_on_complete=sync_on_complete,
            join_threshold=join_threshold,
            cancel_remaining=cancel_remaining,
            max_concurrency=max_concurrency,
        )

        # Create instance stages
        instance_ref_ids: list[str] = []
        for i in range(count):
            instance_ref_id = f"{parent_stage.ref_id}_instance_{i}"
            instance_ref_ids.append(instance_ref_id)

            ctx: dict[str, Any] = {
                "_mi_parent_ref_id": parent_stage.ref_id,
                "_mi_instance_index": i,
            }
            if instance_contexts and i < len(instance_contexts):
                ctx.update(instance_contexts[i])
            if max_concurrency > 0:
                ctx[KEY] = instance_group(parent_stage.ref_id)
                ctx[LIMIT] = max_concurrency

            instance = StageExecution.create(
                type=instance_type,
                name=f"{instance_name_prefix} [{i}]",
                ref_id=instance_ref_id,
                context=ctx,
                requisite_stage_ref_ids={parent_stage.ref_id},
            )
            stages.append(instance)

        # Create join stage if sync_on_complete
        if sync_on_complete and instance_ref_ids:
            join_ref_id = f"{parent_stage.ref_id}_mi_join"

            # Determine join type
            join_type = JoinType.N_OF_M if join_threshold > 0 else JoinType.AND

            join_stage = StageExecution.create(
                type="noop",
                name=f"{parent_stage.name} [MI Join]",
                ref_id=join_ref_id,
                requisite_stage_ref_ids=set(instance_ref_ids),
            )
            join_stage.join_type = join_type
            join_stage.join_threshold = join_threshold
            stages.append(join_stage)

        return stages

    @staticmethod
    def create_from_context(
        parent_stage: StageExecution,
        count_key: str,
        instance_type: str = "",
        instance_name_prefix: str = "Instance",
        sync_on_complete: bool = True,
        join_threshold: int = 0,
        cancel_remaining: bool = False,
        max_concurrency: int = 0,
    ) -> list[StageExecution]:
        """Create instances with count from context (WCP-14).

        When parent_stage.context has count_key, the instances are created here. When it does not, the
        engine creates them when the parent completes, from the parent's outputs or its context, which
        holds the outputs of the stages before it. The parent ends TERMINAL if neither has the key then.

        Args:
            parent_stage: The MI parent stage
            count_key: Context key holding the instance count
            instance_type: Type for instance stages
            instance_name_prefix: Prefix for instance stage names
            sync_on_complete: Whether to synchronize
            join_threshold: N-of-M threshold
            cancel_remaining: Deprecated and refused; True raises NotImplementedError. Removed in 2.0.
            max_concurrency: How many instances hold a slot at once (0 = no limit)

        Returns:
            The instances and their join, or only the join ``<parent ref_id>_mi_join`` when the instances
            are created at run time. Their type then needs a registered StageDefinitionBuilder.
        """
        require_max_concurrency(max_concurrency)
        if count_key not in parent_stage.context:
            if cancel_remaining:
                raise NotImplementedError("cancel_remaining is not implemented; remove the argument")
            config = MultiInstanceConfig(
                count_from_context=count_key,
                sync_on_complete=sync_on_complete,
                join_threshold=join_threshold,
                instance_type=instance_type or parent_stage.type,
                max_concurrency=max_concurrency,
                instance_name_prefix=instance_name_prefix,
            )
            return _counted_when_complete(parent_stage, config)
        count = int(parent_stage.context[count_key])
        if count <= 0:
            return []

        stages = MultiInstanceBuilder.create_fixed(
            parent_stage=parent_stage,
            count=count,
            instance_type=instance_type,
            instance_name_prefix=instance_name_prefix,
            sync_on_complete=sync_on_complete,
            join_threshold=join_threshold,
            cancel_remaining=cancel_remaining,
            max_concurrency=max_concurrency,
        )
        if parent_stage.mi_config is not None:
            parent_stage.mi_config.count_from_context = count_key
        return stages

    @staticmethod
    def create_from_collection(
        parent_stage: StageExecution,
        collection_key: str,
        instance_type: str = "",
        instance_name_prefix: str = "Instance",
        sync_on_complete: bool = True,
        item_context_key: str = "item",
        max_concurrency: int = 0,
    ) -> list[StageExecution]:
        """Create one instance per item in a context collection (WCP-14 variant).

        When parent_stage.context lacks collection_key, the engine creates the instances when the parent
        completes, as create_from_context does.

        Args:
            parent_stage: The MI parent stage
            collection_key: Context key holding a list of items
            instance_type: Type for instance stages
            instance_name_prefix: Prefix for instance stage names
            sync_on_complete: Whether to synchronize
            item_context_key: Context key to set the item on each instance
            max_concurrency: How many instances hold a slot at once (0 = no limit)

        Returns:
            The instances and their join, or only the join when the instances are created at run time
        """
        require_max_concurrency(max_concurrency)
        if collection_key not in parent_stage.context:
            config = MultiInstanceConfig(
                collection_from_context=collection_key,
                sync_on_complete=sync_on_complete,
                instance_type=instance_type or parent_stage.type,
                max_concurrency=max_concurrency,
                instance_name_prefix=instance_name_prefix,
                item_context_key=item_context_key,
            )
            return _counted_when_complete(parent_stage, config)
        collection = parent_stage.context[collection_key]
        if not isinstance(collection, list) or not collection:
            return []

        instance_contexts = [{item_context_key: item} for item in collection]

        stages = MultiInstanceBuilder.create_fixed(
            parent_stage=parent_stage,
            count=len(collection),
            instance_type=instance_type,
            instance_name_prefix=instance_name_prefix,
            sync_on_complete=sync_on_complete,
            instance_contexts=instance_contexts,
            max_concurrency=max_concurrency,
        )
        if parent_stage.mi_config is not None:
            parent_stage.mi_config.collection_from_context = collection_key
        return stages

    @staticmethod
    def create_dynamic(
        parent_stage: StageExecution,
        instance_type: str = "",
        instance_name_prefix: str = "Instance",
        initial_count: int = 0,
        max_concurrency: int = 0,
    ) -> list[StageExecution]:
        """Create a dynamic MI setup (WCP-15).

        Instances can be added while the parent runs, with Orchestrator.add_multi_instance
        or an AddMultiInstance message. An added instance starts at once, or when a slot
        is free where max_concurrency is set. An initial instance starts when the parent
        completes.

        Args:
            parent_stage: The MI parent stage
            instance_type: Type for instance stages
            instance_name_prefix: Prefix for instance stage names
            initial_count: Optional initial instances to create
            max_concurrency: How many instances, initial and added, hold a slot at once (0 = no limit)

        Returns:
            The initial instances followed by the join stage ``<parent ref_id>_mi_join``.
            The join requires the parent, every initial instance and every instance
            added later; a stage that must wait for all of them requires the join.
        """
        require_max_concurrency(max_concurrency)
        kind = instance_type or parent_stage.type
        require_instance_builder(kind, parent_stage.ref_id)
        stages: list[StageExecution] = []
        if initial_count > 0:
            stages = MultiInstanceBuilder.create_fixed(
                parent_stage=parent_stage,
                count=initial_count,
                instance_type=kind,
                instance_name_prefix=instance_name_prefix,
                sync_on_complete=False,
                max_concurrency=max_concurrency,
            )
        parent_stage.mi_config = MultiInstanceConfig(
            count=initial_count,
            allow_dynamic=True,
            sync_on_complete=True,
            instance_type=kind,
            max_concurrency=max_concurrency,
        )
        parent_stage.context["_mi_instance_count"] = initial_count
        stages.append(
            StageExecution.create(
                type="noop",
                name=f"{parent_stage.name} [MI Join]",
                ref_id=f"{parent_stage.ref_id}_mi_join",
                requisite_stage_ref_ids={parent_stage.ref_id, *(s.ref_id for s in stages)},
            )
        )
        return stages


def _counted_when_complete(parent_stage: StageExecution, config: MultiInstanceConfig) -> list[StageExecution]:
    parent_stage.mi_config = config
    if not config.sync_on_complete:
        return []
    return [
        StageExecution.create(
            type="noop",
            name=f"{parent_stage.name} [MI Join]",
            ref_id=f"{parent_stage.ref_id}_mi_join",
            requisite_stage_ref_ids={parent_stage.ref_id},
        )
    ]


def require_instance_builder(instance_type: str, parent_ref_id: str) -> None:
    """Refuse a dynamic multi-instance stage whose instances would have no tasks."""
    from stabilize.stages.builder import get_default_factory

    if get_default_factory().has(instance_type):
        return
    raise ValueError(
        f"dynamic multi-instance stage {parent_ref_id!r}: no StageDefinitionBuilder is registered for "
        f"instance type {instance_type!r}, so every added instance would complete having run nothing. "
        "Register one with stabilize.stages.builder.register_builder() before building the workflow "
        "and in each worker process."
    )
