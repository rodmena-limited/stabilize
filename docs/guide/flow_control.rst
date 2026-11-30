Flow Control
============

Stabilize implements all 43 Workflow Control-Flow Patterns (WCP) catalogued by
van der Aalst et al. This guide covers basic patterns first, then advanced
patterns introduced in v0.18.

.. contents:: On this page
   :local:
   :depth: 2

Basic Patterns
--------------

Sequence (WCP-1)
~~~~~~~~~~~~~~~~

Stages execute one after another via ``requisite_stage_ref_ids``:

.. code-block:: python

    stages=[
        StageExecution(ref_id="A", ...),
        StageExecution(ref_id="B", requisite_stage_ref_ids={"A"}, ...),
        StageExecution(ref_id="C", requisite_stage_ref_ids={"B"}, ...),
    ]

Parallel Split / AND-Split (WCP-2)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Multiple stages depending on the same upstream run in parallel automatically:

.. code-block:: python

    #      A
    #     / \
    #    B   C
    #     \ /
    #      D

    stages=[
        StageExecution(ref_id="A", ...),
        StageExecution(ref_id="B", requisite_stage_ref_ids={"A"}, ...),
        StageExecution(ref_id="C", requisite_stage_ref_ids={"A"}, ...),
        StageExecution(ref_id="D", requisite_stage_ref_ids={"B", "C"}, ...),
    ]

Synchronization / AND-Join (WCP-3)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Stage D above waits for **all** upstreams to complete before starting. This is
the default ``join_type=JoinType.AND``.

Exclusive Choice / XOR-Split (WCP-4)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``stageEnabled`` in stage context or ``TaskResult.jump_to()`` for dynamic
routing:

.. code-block:: python

    # Option 1: Conditional stage enablement
    StageExecution(
        ref_id="deploy_prod",
        context={"stageEnabled": {"type": "expression", "expression": "env == 'production'"}},
        ...
    )

    # Option 2: Dynamic routing via jump_to
    class RouterTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            if stage.context.get("tests_passed"):
                return TaskResult.jump_to("deploy_stage")
            else:
                return TaskResult.jump_to("fix_stage")

Simple Merge / XOR-Join (WCP-5)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A stage with a single ``requisite_stage_ref_id`` that serves as a merge point
when only one upstream branch is ever active.


Advanced Branching Patterns
---------------------------

OR-Split / Multi-Choice (WCP-6)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Diverge into multiple branches where **one or more** are chosen based on
conditions. Set ``split_type=SplitType.OR`` and provide per-downstream
conditions in ``split_conditions``:

.. code-block:: python

    from stabilize.models.stage import SplitType

    # Triage stage: dispatch police and/or ambulance and/or fire
    StageExecution(
        ref_id="triage",
        type="triage",
        name="Triage",
        split_type=SplitType.OR,
        split_conditions={
            "police": "emergency_type == 'crime' or emergency_type == 'accident'",
            "ambulance": "injury_severity > 0",
            "fire": "fire_detected == True",
        },
        ...
    ),
    StageExecution(ref_id="police", requisite_stage_ref_ids={"triage"}, ...),
    StageExecution(ref_id="ambulance", requisite_stage_ref_ids={"triage"}, ...),
    StageExecution(ref_id="fire", requisite_stage_ref_ids={"triage"}, ...),

Conditions are evaluated using the safe expression evaluator
(``stabilize.expressions.evaluate_expression``). Expressions can reference
values from both ``stage.context`` and ``stage.outputs``.

A downstream stage with no entry in ``split_conditions`` is started whatever the
other conditions say. Use one as the fallback branch.

A downstream stage whose condition is false is ``SKIPPED``, and so is one whose
condition cannot be evaluated, which the engine logs as a warning. When no
condition is true, the conditioned branches are all ``SKIPPED`` and the workflow
carries on from there: a stage that requires only skipped branches is skipped
too, and the workflow can end ``SUCCEEDED`` with none of the branches run. Up to
0.37.0 the engine started the first downstream stage in that case, although its
condition was false.

Supported expression syntax:

- Comparisons: ``==``, ``!=``, ``<``, ``<=``, ``>``, ``>=``, ``in``, ``not in``
- Boolean: ``and``, ``or``, ``not``
- Literals: strings, numbers, ``True``, ``False``, ``None``
- Context lookups: ``key_name``, ``nested.key``, ``dict["key"]``

Branches with conditions that evaluate to ``False`` are automatically skipped,
and so is everything behind them — see `Branch pruning`_.

Branch pruning
~~~~~~~~~~~~~~

A branch a split did not choose does not run, and neither does anything
downstream of it. The rule the engine applies is:

    A stage is pruned when **every** one of its incoming edges is dead. An edge
    is dead when the upstream split de-selected this stage, or when the upstream
    was itself pruned.

The decision is made at each stage's own readiness evaluation, which is the only
place where all of that stage's upstreams are visible. That matters for a
diamond: a stage with one de-selected parent and one live parent still carries a
token from the live one, so it runs — exactly once.

A pruned stage is marked ``SKIPPED``. A join whose every branch was de-selected
is pruned too, rather than firing on a path no token reached.

.. note::

   **Behaviour change in 0.27.0.** Before this, a de-selected branch deeper than
   one stage ran anyway, because ``SKIPPED`` counts as "upstream satisfied". A
   gate stage was therefore not a gate: a disabled deploy branch still deployed.
   If you were relying on that, the branch you want should be selected by the
   split's condition rather than reached around it.

``stageEnabled`` is deliberately **not** a prune. A stage disabled that way still
lets its successor run, so a skipped optional step in a linear pipeline behaves
as it always has. Use ``split_type=SplitType.OR`` with ``split_conditions`` when
you want the whole branch gated.

OR-Join / Structured Synchronizing Merge (WCP-7)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Wait only for **activated** branches from a paired OR-split. Set
``join_type=JoinType.OR``. The OR-split records activated branch ref_ids in
the join stage's context under ``_activated_branches``:

.. code-block:: python

    from stabilize.models.stage import JoinType

    StageExecution(
        ref_id="merge",
        join_type=JoinType.OR,
        requisite_stage_ref_ids={"police", "ambulance", "fire"},
        ...
    )

The merge stage fires as soon as all **activated** upstreams complete. Skipped
branches are ignored.

Multi-Merge (WCP-8)
~~~~~~~~~~~~~~~~~~~~

Each upstream completion independently triggers the merge stage — no
synchronization. Three upstreams means the merge stage runs three times:

.. code-block:: python

    StageExecution(
        ref_id="quality_review",
        join_type=JoinType.MULTI_MERGE,
        requisite_stage_ref_ids={"foundations", "materials", "laborers"},
        ...
    )

Each firing can tell which branch triggered it via
``stage.context["_mm_trigger"]``.

Three limits, stated rather than implied:

* Firings are **serialised**, not concurrent.
* ``stage.outputs`` holds the **last** firing; earlier ones are archived in
  ``stage.context["_mm_firings"]``.
* The multiplicity **does not propagate**: the merge stage's own downstream runs
  once, not once per firing. Carrying a thread of control per token would need a
  separate stage row per token, which this model does not have.

Discriminator / 1-out-of-N Join (WCP-9)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Fire on the **first** upstream completion, ignore the rest:

.. code-block:: python

    # Check breathing and check pulse run in parallel.
    # Start triage as soon as the first check completes.
    StageExecution(
        ref_id="triage",
        join_type=JoinType.DISCRIMINATOR,
        requisite_stage_ref_ids={"check_breathing", "check_pulse"},
        ...
    )

N-of-M Partial Join (WCP-30)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Fire when N of M upstreams complete:

.. code-block:: python

    # 5 reviewers assigned, proceed after 3 respond
    StageExecution(
        ref_id="proceed",
        join_type=JoinType.N_OF_M,
        join_threshold=3,
        requisite_stage_ref_ids={"r1", "r2", "r3", "r4", "r5"},
        ...
    )


State-Based Patterns
--------------------

Deferred Choice (WCP-16)
~~~~~~~~~~~~~~~~~~~~~~~~~~

A race between branches. Group competing stages with ``deferred_choice_group``.
The losers end SKIPPED and carry ``_pruned`` in their context; the edges out of them are
dead, so a stage downstream of the group runs once the winner reaches it, and the
workflow completes through the winner's path.

.. code-block:: python

    # Agent picks up complaint OR manager escalation timer fires
    StageExecution(
        ref_id="agent_contact",
        deferred_choice_group="complaint_response",
        context={"deferredChoiceClaim": "on_complete"},
        ...
    ),
    StageExecution(
        ref_id="escalate_to_manager",
        type="timer",
        deferred_choice_group="complaint_response",
        context={"deferredChoiceClaim": "on_complete", "duration_seconds": 1800},
        ...
    ),

The timer must not win the moment it starts, which is what the default would
give it. This group therefore decides on completion.

``deferredChoiceClaim`` on each member's context says when the group is decided.

* ``on_start`` (the default): the first member to start wins and the others are pruned
  before they run. Use it when starting is the event, for example two operators racing
  to pick up a case.
* ``on_complete``: every member starts; the first to complete wins, and its live siblings
  are pruned (a running task is cancelled and its ``on_cancel`` hook runs). Use it for a
  timer against a signal wait: the timer only wins if it fires before the signal arrives.
  A member that fails while a sibling is still live is pruned, marked
  ``_deferred_choice_failed`` and keeps its ``exception``. When every member has failed,
  the group fails once.

All members of a group must name the same mode. ``Workflow.create`` refuses a mix.

.. code-block:: python

    StageExecution(ref_id="await_signal", type="wait_signal",
                   deferred_choice_group="approval",
                   context={"deferredChoiceClaim": "on_complete"}),
    StageExecution(ref_id="escalate", type="timer",
                   deferred_choice_group="approval",
                   context={"deferredChoiceClaim": "on_complete", "duration_seconds": 3600}),

Milestone Gating (WCP-18)
~~~~~~~~~~~~~~~~~~~~~~~~~~~

An activity is only enabled when a milestone stage is in a required status. If
the milestone has already passed, the activity is skipped:

.. code-block:: python

    # Route change is only allowed while the ticket is RUNNING (not yet issued)
    StageExecution(
        ref_id="route_change",
        milestone_ref_id="issue_ticket",
        milestone_status="RUNNING",
        ...
    ),

Mutual Exclusion / Critical Section (WCP-17, 39, 40)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Prevent concurrent execution of stages sharing a critical resource. Stages
with the same ``mutex_key`` cannot run simultaneously:

.. code-block:: python

    # Two branches both access a shared database
    StageExecution(
        ref_id="update_inventory",
        mutex_key="shared_db",
        ...
    ),
    StageExecution(
        ref_id="update_ledger",
        mutex_key="shared_db",
        ...
    ),

When a mutex-blocked stage tries to start, it is re-queued with a delay until
the lock holder completes.


Cancellation Patterns
---------------------

Cancel Task (WCP-19)
~~~~~~~~~~~~~~~~~~~~~

Cancel a running stage via ``CancelStage`` message. Tasks have an ``on_cancel()``
hook for cleanup.

Cancel Case (WCP-20)
~~~~~~~~~~~~~~~~~~~~~~

Cancel an entire workflow via ``CancelWorkflow`` message. Propagates
``CancelStage`` to all active stages.

Cancel Region (WCP-25)
~~~~~~~~~~~~~~~~~~~~~~~~

Cancel all stages in a named region at once. Tag stages with
``cancel_region``:

.. code-block:: python

    from stabilize.queue.messages import CancelRegion

    # Tag stages with a region name
    StageExecution(ref_id="access_evidence_1", cancel_region="evidence_access", ...),
    StageExecution(ref_id="access_evidence_2", cancel_region="evidence_access", ...),

    # Cancel all stages in the region
    queue.push(CancelRegion(
        execution_type="workflow",
        execution_id=workflow.id,
        region="evidence_access",
    ))


Trigger Patterns (Signals)
--------------------------

Stabilize supports external signal-based triggers with two semantics:

TaskResult.suspend()
~~~~~~~~~~~~~~~~~~~~~

A task can suspend itself to wait for an external signal:

.. code-block:: python

    from stabilize import Task, TaskResult

    class ApprovalTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            # Check if we've received the signal
            signal_name = stage.context.get("_signal_name")
            if signal_name == "approved":
                return TaskResult.success(
                    outputs={"approved_by": stage.context.get("_signal_data", {}).get("user")}
                )

            # Suspend and wait for signal
            return TaskResult.suspend()

Waking a suspended task after a time
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

From 0.38.0 a task can ask to be woken if no signal arrives in time:

.. code-block:: python

    from datetime import timedelta

    class AwaitCallback(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            name = stage.context.get("_signal_name")
            if name == "callback.received":
                return TaskResult.success()
            if name == "callback.backstop":
                return self.poll_the_other_service(stage)
            return TaskResult.suspend(wake_after=timedelta(seconds=60), wake_signal="callback.backstop")

The engine queues the wake in the transaction that stores the stage ``SUSPENDED``.
When it is due, the task runs again with ``_signal_name`` equal to ``wake_signal``
(``"wake"`` when you give none) and ``_signal_data`` equal to ``{}``. Choose a name
no outside sender uses and the name tells a wake from a signal.

When another signal resumes the stage first, the wake queued for that suspension
is dropped on arrival. It does not resume a later suspension of the same stage.
Recovery re-issues a wake that is due when no message for the stage is queued.
A task should not push its own wake from ``execute``: that push commits before the
stage is ``SUSPENDED``, and a transient signal for a stage that is not suspended
is discarded.

Transient Trigger (WCP-23)
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Send a signal to a stage. If the stage is not currently ``SUSPENDED``, the
signal is **discarded**:

.. code-block:: python

    from stabilize.queue.messages import SignalStage

    queue.push(SignalStage(
        execution_type="workflow",
        execution_id=workflow.id,
        stage_id=stage.id,
        signal_name="approved",
        signal_data={"user": "alice"},
        persistent=False,  # Transient — discarded if not ready
    ))

Persistent Trigger (WCP-24)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Like a transient trigger, but the signal is **buffered** if the stage is not
yet suspended. Buffered signals are automatically consumed when the stage
enters ``SUSPENDED`` status:

.. code-block:: python

    queue.push(SignalStage(
        execution_type="workflow",
        execution_id=workflow.id,
        stage_id=stage.id,
        signal_name="data_ready",
        signal_data={"batch_id": 42},
        persistent=True,  # Buffered until stage is ready
    ))

Signal data is available in the resumed task via ``stage.context["_signal_name"]``
and ``stage.context["_signal_data"]``.

.. warning::

   **A signal that is re-sent on a timer must be transient.** Persistence is for
   signals that are sent **once** and must not be missed. A repeated signal is
   already its own retry, so buffering it is buffering forever: losing one
   transient wake costs a single poll interval, while buffering every wake costs
   unbounded storage for as long as the producer runs.

   Use ``persistent=True`` for a one-shot event (an approval, a batch landing).
   Use ``persistent=False`` for anything a poller emits on a schedule.

Bounds on buffering
^^^^^^^^^^^^^^^^^^^

Two limits keep the buffer from growing without end:

*   A signal targeting a stage whose status is **complete** (``SUCCEEDED``,
    ``TERMINAL``, ``CANCELED``, ``STOPPED``, ``SKIPPED``, ``FAILED_CONTINUE``)
    is **refused**, not buffered. Such a stage can never re-enter ``SUSPENDED``,
    so the entry could never be consumed. The refusal is logged at ``WARNING``
    on the first occurrence per stage and then at decade boundaries
    (1, 10, 100, 1000, ...), carrying the running count.

*   The buffer holds at most ``STABILIZE_SIGNAL_BUFFER_MAX`` entries per stage
    (default ``1000``). A signal arriving at a full buffer is refused and moved
    to the dead-letter queue with reason ``signal_buffer_full``, so it remains
    inspectable and replayable rather than silently dropped.

A stage's buffer is cleared when the stage reaches a complete status. To reclaim
buffers already stranded in a database by an earlier version:

.. code-block:: bash

    stabilize prune-signals --db-url postgres://... --dry-run
    stabilize prune-signals --db-url postgres://...

``--dry-run`` reports how many stage rows carry a buffer without modifying them.
By default only completed stages are stripped; ``--include-active`` also strips
stages that could still consume their buffer.

For a staged rollout against a large database, ``--status`` narrows the blast
radius to named statuses (repeatable), so a small set of rows can be cleaned and
inspected before the rest:

.. code-block:: bash

    stabilize prune-signals --db-url ... --status SUCCEEDED --dry-run
    stabilize prune-signals --db-url ... --status SUCCEEDED
    stabilize prune-signals --db-url ... --status CANCELED --status TERMINAL

An unrecognised status name is rejected rather than matching no rows, so a typo
cannot report a successful cleanup of zero.


Iteration Patterns
------------------

Arbitrary Cycles (WCP-10)
~~~~~~~~~~~~~~~~~~~~~~~~~~

``TaskResult.jump_to()`` enables jumping to any stage (forward or backward).
The target stage is reset to ``NOT_STARTED``. A stage may jump 10 times by default,
which prevents infinite loops (see Jump Count Limiting).

Structured Loops (WCP-21)
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``LoopBuilder`` for structured while and repeat-until patterns:

.. code-block:: python

    from stabilize.stages.loop_builder import LoopBuilder

    # While loop: check condition first, then execute body
    stages = LoopBuilder.while_loop(
        condition="iteration_count < max_iterations",
        body_stages=[stage_a, stage_b],
        loop_ref_prefix="retry_loop",
        max_iterations=100,
    )

    # Repeat-until loop: execute body first, then check condition
    stages = LoopBuilder.repeat_until(
        condition="tests_passed == True",
        body_stages=[stage_a, stage_b],
        loop_ref_prefix="test_loop",
    )

**Loop state.** The condition publishes the loop's variables as outputs, and the
loop-back carries them forward on the jump. A body stage therefore reads the
current values from ``stage.context`` and returns updated ones as
``TaskResult.outputs``:

.. code-block:: python

    class Attempt(Task):
        def execute(self, stage):
            n = stage.context.get("attempts", 0)
            return TaskResult.success(outputs={"attempts": n + 1,
                                               "tests_passed": run_tests()})

Return loop state as **outputs**. Mutating ``stage.context`` in place does not
persist: the stage is reloaded from the store before a task's result is
processed.

**The condition's identifiers must exist.** A condition naming something nothing
publishes fails the stage and names the identifier, rather than evaluating to
``False`` and spinning silently to the bound. In the ``repeat_until`` example
above, the body must publish ``tests_passed``.

**Reaching max_iterations** exits the loop and lets the workflow continue past
it, carrying ``loop_exhausted: True`` downstream and recording
``FAILED_CONTINUE`` on the loop's terminating stage. A ``while`` loop that never
satisfies its guard is a bug, so it is visible — but it does not halt the
workflow, and a post-loop stage can branch on ``loop_exhausted`` to compensate.

**Nesting works.** An inner loop gets a full, independent budget on every pass of
the outer loop.

Recursion / Sub-Workflows (WCP-22)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``SubWorkflowTask`` to start a child workflow and wait for its completion:

.. code-block:: python

    from stabilize.tasks.sub_workflow import SubWorkflowTask

    registry.register("sub_workflow", SubWorkflowTask)

    StageExecution(
        ref_id="resolve_sub_defects",
        type="sub_workflow",
        context={
            "_sub_workflow_config": {
                "name": "Resolve Sub-Defect",
                "application": "defect-tracker",
                "stages": [...],
                "context": {"defect_id": "DEF-456"},
            },
        },
        ...
    )

Recursion depth is tracked via ``_recursion_depth`` (default max: 10). The ``stages``
list holds plain dictionaries, because the configuration lives in the stage context and is
stored as JSON; ``stabilize.models.stage.definition.stage_to_definition`` produces one from a
``StageExecution``.

The task runs on the store and queue of the processor that executes it. The child is
stored and its ``StartWorkflow`` pushed in one transaction, and the child's id is derived
from the parent task's start time and a hash of the tenant, execution, task and
generation. A redelivery after a crash therefore finds the child it already stored. A
sub-workflow inside a loop starts a new child on each pass. ``sub_workflow_timeout_seconds``
in the stage context bounds the whole child run. Without it there is no cap. Cancelling
the parent task, or its timeout, cancels the child. A child that has already finished when
the timeout is noticed, for example after an engine outage, gives the parent its own
result. The task cannot run under process
isolation, because the worker process has no store or queue.


Multiple Instance Patterns
--------------------------

Use ``MultiInstanceBuilder`` to create parallel instances of a stage.

Fixed Count (WCP-12, 13)
~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

    from stabilize.stages.multi_instance_builder import MultiInstanceBuilder

    parent = StageExecution(ref_id="review", type="review", name="Review", ...)

    # WCP-13: 6 reviewers, wait for all
    instance_stages = MultiInstanceBuilder.create_fixed(
        parent_stage=parent,
        count=6,
        instance_type="review",
        instance_name_prefix="Reviewer",
        sync_on_complete=True,
    )

    # WCP-12: Fire and forget (no synchronization)
    instance_stages = MultiInstanceBuilder.create_fixed(
        parent_stage=parent,
        count=3,
        sync_on_complete=False,
    )

Runtime Count from Context (WCP-14)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

    parent = StageExecution(
        ref_id="review", type="review", name="Review",
        context={"num_reviewers": 4},
        ...
    )

    instance_stages = MultiInstanceBuilder.create_from_context(
        parent_stage=parent,
        count_key="num_reviewers",
    )

Collection-Based Instances
~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

    parent = StageExecution(
        ref_id="process_items", type="process", name="Process",
        context={"items": ["item_a", "item_b", "item_c"]},
        ...
    )

    instance_stages = MultiInstanceBuilder.create_from_collection(
        parent_stage=parent,
        collection_key="items",
        item_context_key="current_item",
    )

Dynamic Instances (WCP-15)
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Instances can be added while the parent stage runs:

.. code-block:: python

    parent = StageExecution(ref_id="plan", type="plan", name="Plan", ...)
    stages = MultiInstanceBuilder.create_dynamic(
        parent_stage=parent,
        instance_type="worker",
        initial_count=0,
    )
    report = StageExecution(
        ref_id="report", type="report", name="Report",
        requisite_stage_ref_ids={"plan_mi_join"},
        ...
    )
    workflow = Workflow.create(
        application="app", name="plan", stages=[parent, *stages, report],
    )

    # While the parent is RUNNING:
    instance = orchestrator.add_multi_instance(
        workflow.id,
        parent.id,
        {"item": "new_item"},
    )

``create_dynamic`` returns the initial instances followed by a join stage named
``<parent ref_id>_mi_join``. The join requires the parent, the initial instances and the
instances added later. A stage that has to wait for all of them lists the join as its
requisite, as ``report`` does above. With no instance added, the join runs when the parent
completes. Until 0.37.0 ``create_dynamic(initial_count=0)`` returned an empty list, and a join
built for initial instances did not wait for added ones.

An added instance starts when it is added, while the parent is still RUNNING. An initial
instance starts when the parent completes, as the instances of ``create_fixed`` do. The parent
has not finished when an added instance starts, and its final outputs are not available to that
instance. Pass what the instance needs in its context. An instance added before the parent has
started runs when the parent completes.

Instances are accepted until the parent completes. ``add_multi_instance`` runs in the calling
thread and returns the instance once it is stored, together with its place in the join and its
``StartStage`` message. A planner that has called it for its last item can complete at once. It
raises ``stabilize.errors.MultiInstanceRefusedError`` when the stage cannot take an instance,
and stores nothing. The error's ``refusal`` is one of:

``not_multi_instance``
    The stage has no multi-instance configuration.

``not_dynamic``
    The stage was not built with ``create_dynamic``.

``parent_complete``
    The stage has completed.

``no_builder``
    No ``StageDefinitionBuilder`` is registered for the instance type in the calling process.

``join_started``
    The join has already started. This happens after the stage has been restarted: the join ran
    when the stage first completed and cannot wait for another instance.

A failed instance fails the workflow, and the stages after the join do not run.

The ``AddMultiInstance`` message asks for the same thing through the queue:

.. code-block:: python

    from stabilize.queue.messages import AddMultiInstance

    queue.push(AddMultiInstance(
        execution_type="workflow",
        execution_id=workflow.id,
        stage_id=parent.id,
        instance_context={"item": "new_item"},
    ))

The sender gets no answer. A message that is handled after the parent has completed is refused:
the handler adds no instance, writes ``refusal``, ``reason`` and ``instance_type`` to the parent's
context under ``_mi_dynamic_refused``, logs the refusal at ERROR and acknowledges the message. The
other four refusals are recorded the same way. Call ``add_multi_instance`` where the sender has
to know that the instance exists.

An added instance has no tasks of its own. It takes the ``instance_type`` given to
``create_dynamic`` (the parent's type when none is given), and the ``StageDefinitionBuilder``
registered for that type builds its tasks when it starts. ``create_dynamic`` refuses a type
with no registered builder.

N-of-M with Multiple Instances (WCP-34)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

    # Proceed after 3 of 5 reviewers respond
    instance_stages = MultiInstanceBuilder.create_fixed(
        parent_stage=parent,
        count=5,
        join_threshold=3,
    )

The two instances past the threshold finish on their own. ``cancel_remaining``
is accepted for compatibility and refused when set. Every instance is
dispatched when the parent completes, and by the time the threshold is reached
the remaining instances are already running. The parameter is deprecated and
is removed in 2.0.


Synthetic Stages
----------------

Synthetic stages are dynamically injected stages that run before, after, or on failure of a parent stage. They're used for setup, cleanup, validation, and rollback.

SyntheticStageOwner Enum
~~~~~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

    from stabilize.models.stage import SyntheticStageOwner

    SyntheticStageOwner.STAGE_BEFORE  # Runs before parent's tasks
    SyntheticStageOwner.STAGE_AFTER   # Runs after parent completes

Creating Synthetic Stages
~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``StageExecution.create_synthetic()`` to create synthetic stages:

.. code-block:: python

    from stabilize import StageExecution, TaskExecution
    from stabilize.models.stage import SyntheticStageOwner

    validation = StageExecution.create_synthetic(
        type="shell",
        name="Validate Configuration",
        parent=parent_stage,
        owner=SyntheticStageOwner.STAGE_BEFORE,
        context={"command": "validate-config.sh"},
        tasks=[
            TaskExecution.create("Validate", "shell", stage_start=True, stage_end=True)
        ],
    )

StageDefinitionBuilder
~~~~~~~~~~~~~~~~~~~~~~~

Create custom builders to define synthetic stages for your stage types:

.. code-block:: python

    from stabilize import StageExecution, TaskExecution
    from stabilize.stages.builder import StageDefinitionBuilder
    from stabilize.dag.graph import StageGraphBuilder
    from stabilize.models.stage import SyntheticStageOwner

    class DeployStageBuilder(StageDefinitionBuilder):
        @property
        def type(self) -> str:
            return "deploy"

        def build_tasks(self, stage: StageExecution) -> list[TaskExecution]:
            return [
                TaskExecution.create(
                    name="Deploy Application",
                    implementing_class="shell",
                    stage_start=True,
                    stage_end=True,
                ),
            ]

        def before_stages(
            self,
            stage: StageExecution,
            graph: StageGraphBuilder,
        ) -> None:
            """Add validation stage that runs BEFORE deploy tasks."""
            validation = StageExecution.create_synthetic(
                type="shell",
                name="Validate Configuration",
                parent=stage,
                owner=SyntheticStageOwner.STAGE_BEFORE,
                context={"command": "validate-config.sh"},
                tasks=[
                    TaskExecution.create("Validate", "shell", stage_start=True, stage_end=True)
                ],
            )
            graph.add(validation)

        def after_stages(
            self,
            stage: StageExecution,
            graph: StageGraphBuilder,
        ) -> None:
            """Add notification stage that runs AFTER deploy succeeds."""
            notify = StageExecution.create_synthetic(
                type="http",
                name="Send Notification",
                parent=stage,
                owner=SyntheticStageOwner.STAGE_AFTER,
                context={"url": "https://hooks.slack.com/...", "method": "POST"},
                tasks=[
                    TaskExecution.create("Notify", "http", stage_start=True, stage_end=True)
                ],
            )
            graph.add(notify)

        def on_failure_stages(
            self,
            stage: StageExecution,
            graph: StageGraphBuilder,
        ) -> None:
            """Add rollback stage that runs ONLY if deploy fails."""
            rollback = StageExecution.create_synthetic(
                type="shell",
                name="Rollback Deployment",
                parent=stage,
                owner=SyntheticStageOwner.STAGE_AFTER,
                context={"command": "rollback.sh"},
                tasks=[
                    TaskExecution.create("Rollback", "shell", stage_start=True, stage_end=True)
                ],
            )
            graph.add(rollback)

Registering Builders
~~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

    from stabilize.stages.builder import register_builder, StageDefinitionBuilderFactory

    # Option 1: Use global factory
    register_builder(DeployStageBuilder())

    # Option 2: Create custom factory
    factory = StageDefinitionBuilderFactory()
    factory.register(DeployStageBuilder())

Execution Order
~~~~~~~~~~~~~~~~

1. ``before_stages()`` synthetic stages execute first (in dependency order)
2. Parent stage's tasks execute
3. ``after_stages()`` synthetic stages execute (on success)
4. ``on_failure_stages()`` synthetic stages execute (on failure only)

The ``ContinueParentStageHandler`` manages transitions between synthetic stages and notifies the parent when all children complete.

Concurrency Limits
------------------

Limit concurrent executions for a specific pipeline configuration.

.. code-block:: python

    config = {
        "limitConcurrent": True,
        "maxConcurrentExecutions": 5,
        "keepWaitingPipelines": True
    }

If the limit is reached, new executions enter ``BUFFERED`` state and are started automatically when slots free up.

``keepWaitingPipelines`` decides what happens to the executions that still do not fit when a slot frees.
With ``True`` they stay ``BUFFERED`` and wait for the next slot. With ``False``, which is the default,
the engine starts as many as there are free slots and cancels the others.

Dynamic Routing
---------------

Dynamic routing allows tasks to redirect execution to a different stage based on runtime conditions. This enables patterns like retry loops, conditional branching, and error recovery flows.

TaskResult.jump_to()
~~~~~~~~~~~~~~~~~~~~

Use ``TaskResult.jump_to()`` to redirect execution to another stage:

.. code-block:: python

    from stabilize import Task, TaskResult, StageExecution

    class RouterTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            if stage.context.get("tests_passed"):
                return TaskResult.success()
            else:
                # Jump to another stage with context
                return TaskResult.jump_to(
                    "implement_stage",
                    context={"retry_reason": "tests failed"}
                )

The target stage is reset to ``NOT_STARTED`` and re-executed with the merged context.

Jump Count Limiting
~~~~~~~~~~~~~~~~~~~

To prevent infinite loops, jump count is tracked and limited:

- Default maximum: 10 jumps, counted on the stage that jumps. The count is kept in that
  stage's ``_jump_count`` and copied to the target, so two stages that jump independently
  each have their own count. It is not one counter for the execution.
- Configurable via ``_max_jumps`` in the execution context, or in the jumping stage's
  context when the execution does not set it
- Jump history recorded in ``_jump_history`` for debugging

.. code-block:: python

    # Set custom max jumps
    execution = Workflow.create(
        ...,
        context={"_max_jumps": 5}
    )

Stateful Retries
~~~~~~~~~~~~~~~~

``TransientError`` supports preserving state across retry attempts with ``context_update``:

.. code-block:: python

    from stabilize import Task, TaskResult, TransientError

    class ProgressTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            processed = stage.context.get("processed_items", 0)
            try:
                new_processed = process_batch(processed)
                return TaskResult.success(outputs={"total": new_processed})
            except RateLimitError:
                # Preserve progress for next retry
                raise TransientError(
                    "Rate limited",
                    retry_after=30,
                    context_update={"processed_items": processed + 10}
                )

The ``context_update`` dict is merged into ``stage.context`` before the retry, allowing tasks to resume from where they left off.


StageExecution Control-Flow Fields Reference
---------------------------------------------

All fields added to ``StageExecution`` for advanced control-flow patterns:

.. list-table::
   :header-rows: 1
   :widths: 25 15 15 45

   * - Field
     - Type
     - Default
     - Description
   * - ``join_type``
     - ``JoinType``
     - ``AND``
     - Join semantics: AND, OR, MULTI_MERGE, DISCRIMINATOR, N_OF_M
   * - ``join_threshold``
     - ``int``
     - ``0``
     - For N_OF_M join: how many upstreams needed (0 = all)
   * - ``split_type``
     - ``SplitType``
     - ``AND``
     - Split semantics: AND (all downstream), OR (conditional)
   * - ``split_conditions``
     - ``dict[str, str]``
     - ``{}``
     - Map of downstream_ref_id to condition expression
   * - ``mi_config``
     - ``MultiInstanceConfig``
     - ``None``
     - Multi-instance configuration
   * - ``deferred_choice_group``
     - ``str``
     - ``None``
     - Group name for deferred choice race
   * - ``milestone_ref_id``
     - ``str``
     - ``None``
     - Ref ID of milestone stage to check
   * - ``milestone_status``
     - ``str``
     - ``None``
     - Required status name of milestone stage
   * - ``mutex_key``
     - ``str``
     - ``None``
     - Named mutex for critical section
   * - ``cancel_region``
     - ``str``
     - ``None``
     - Named region for group cancellation


Key Files
---------

*   ``src/stabilize/stages/builder.py`` - StageDefinitionBuilder and factory
*   ``src/stabilize/dag/graph.py`` - StageGraphBuilder
*   ``src/stabilize/dag/readiness.py`` - Readiness evaluation with join type dispatch
*   ``src/stabilize/expressions.py`` - Safe expression evaluator for conditions
*   ``src/stabilize/models/stage.py`` - JoinType, SplitType enums, all control-flow fields
*   ``src/stabilize/models/multi_instance.py`` - MultiInstanceConfig dataclass
*   ``src/stabilize/stages/multi_instance_builder.py`` - MultiInstanceBuilder
*   ``src/stabilize/stages/loop_builder.py`` - LoopBuilder for structured loops
*   ``src/stabilize/tasks/sub_workflow.py`` - SubWorkflowTask for recursion
*   ``src/stabilize/tasks/result.py`` - TaskResult with jump_to() and suspend()
*   ``src/stabilize/handlers/signal_stage.py`` - SignalStageHandler for triggers
*   ``src/stabilize/handlers/cancel_region.py`` - CancelRegionHandler
*   ``src/stabilize/handlers/add_multi_instance.py`` - AddMultiInstanceHandler
*   ``src/stabilize/handlers/continue_parent_stage.py`` - ContinueParentStageHandler
*   ``src/stabilize/handlers/jump_to_stage.py`` - JumpToStageHandler for dynamic routing
*   ``src/stabilize/errors.py`` - TransientError with context_update parameter
