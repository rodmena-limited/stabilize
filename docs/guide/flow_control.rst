Flow Control
============

Van der Aalst and others catalogued 43 workflow control-flow patterns (WCP). Stabilize has the 28 whose
numbers stand in the headings and sections below. It has no blocking or cancelling discriminator (WCP-28
and WCP-29), no blocking or cancelling partial join (WCP-31 and WCP-32), and it does not split one thread
into several or merge several into one (WCP-41 and WCP-42). Up to 0.41.0 this page said that all 43 were
implemented.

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
carries on from there. A stage that requires only skipped branches is skipped
too, and the workflow can end ``SUCCEEDED`` with none of the branches run. Up to
0.37.0 the engine started the first downstream stage in that case, although its
condition was false.

Supported expression syntax:

- Comparisons: ``==``, ``!=``, ``<``, ``<=``, ``>``, ``>=``, ``in``, ``not in``
- Boolean: ``and``, ``or``, ``not``. ``and`` and ``or`` stop at the first operand that decides
  the result, as they do in Python, and ``a is not None and a.size > 1`` is safe for a missing
  ``a`` (from 0.41.0)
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

The conditions of a split are not evaluated when the splitting stage is itself skipped, by
``stageEnabled`` or because its milestone has passed. All stages behind it then start. They are not
evaluated either when the stage fails, stops or is canceled, and the stages behind it then do not start.

``stageEnabled`` is deliberately **not** a prune. A stage disabled that way still
lets its successor run, so a skipped optional step in a linear pipeline behaves
as it always has. Use ``split_type=SplitType.OR`` with ``split_conditions`` when
you want the whole branch gated.

OR-Join / Structured Synchronizing Merge (WCP-7)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Wait only for the branches that a paired OR-split chose. Set ``join_type=JoinType.OR``:

.. code-block:: python

    from stabilize.models.stage import JoinType

    StageExecution(
        ref_id="merge",
        join_type=JoinType.OR,
        requisite_stage_ref_ids={"police", "ambulance", "fire"},
        ...
    )

The split marks the branches it did not choose as pruned (see `Branch pruning`_), and the join
takes no account of an edge from a pruned branch. The merge stage starts when the remaining
upstreams have completed. An ``AND`` join behind the same split ignores pruned edges too. A join
whose context holds a list of ref_ids under ``_activated_branches`` waits for those upstreams
only. The engine reads that key and does not write it.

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
``stage.context["_mm_trigger"]``. An upstream that an OR-split did not choose starts no firing. A
jump to a multi-merge stage runs it once, without a trigger. A jump forward to one that is in the middle
of a firing waits for the end of that firing. Up to 0.42.0 it interrupted the firing. Up to 0.40.0 a jump
back to a multi-merge stage ran it once for each upstream.

An upstream may complete after the merge stage has. The merge stage then runs once more, and the
workflow does not complete before it has. A firing that is skipped, for example by ``stageEnabled``, does
not end the merge stage, and the next upstream starts another one. Up to 0.41.0 a skipped firing was the
last. Each firing also runs the before-stages and after-stages of
the merge stage. Up to 0.40.0 an upstream that was slower than a whole firing started none. A workflow
that is canceled before the last firing has run ends ``CANCELED``.

An upstream can be restarted after it completed and before the merge stage has run for it. The firing
then waits for the new run of the upstream. If that run stops, is canceled or leaves the merge stage out,
the firing does not take place. The merge stage keeps the status and the outputs of the firing before it,
and the stages behind it start. Up to 0.41.0 the merge stage stayed ``NOT_STARTED``. The workflow then
ended without the stages behind it, or its start was retried until the merge stage ended ``TERMINAL``.

When a backward jump resets the merge stage, the merge stage runs for each upstream that completes
again after the jump. An upstream outside the path of the jump does not complete again. It starts a
firing only if the jump interrupted the one it had started before. When no upstream completes again,
for example because a split now leaves the merge stage out, the merge stage runs once, without a
trigger.

Three limits apply:

* Firings run one after the other.
* ``stage.outputs`` holds the last firing. The earlier ones are in ``stage.context["_mm_firings"]``.
* The stages behind the merge stage run once. They start when no upstream can start another firing, and
  they see the outputs of all firings. This also holds when the last open upstream halts or is left out
  by a split. Up to 0.41.0 they started after the first firing and did not see the later ones.

If an upstream of the merge stage waits for a stage behind it, both wait for good. ``Workflow.create``
raises ``ValueError`` for a workflow in which a milestone makes an upstream wait like this.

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

A discriminator or an N-of-M join starts once. An upstream that completes after the join has
started runs to its end and does not start the join again. The workflow completes when the
stages after the join and the remaining upstreams have all completed.

When a branch has reached the join and too few others are left for the threshold, the join ends
TERMINAL. A branch that waits behind a halted stage does not count as one that is left. Up to 0.41.0 it
did, and the workflow could end ``SUCCEEDED`` although the threshold was missed.

When every branch has stopped, a discriminator or an N-of-M join ends TERMINAL, and so does the workflow. Up
to 0.42.0 the join stayed ``NOT_STARTED`` and the workflow ended ``SUCCEEDED``. This also holds for branches that
wait behind different stopped stages. When one stopped stage alone keeps all branches from the join, for example
a stage before the split, the join does not run and the workflow ends ``SUCCEEDED``, as `When a Branch Halts`_
describes.

A join that all branches have left out is SKIPPED. Up to 0.40.0 it waited for
``max_stage_wait_retries`` deliveries of its ``StartStage``, one hour with the default settings.

Until 0.39.0 a join that had completed left its workflow RUNNING after the last upstream
completed. A join that was still running at that moment was marked TERMINAL after
``max_stage_wait_retries`` deliveries of its ``StartStage``.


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
  ``_deferred_choice_failed`` and keeps its ``exception``. When no other member can win any more,
  because it failed, was skipped or canceled, or waits behind a halted stage, the group fails: the
  member that failed last ends TERMINAL. If all members are skipped, nothing has failed and the
  workflow goes on. A member that is running when the workflow is canceled ends CANCELED.

All members of a group must name the same mode. ``Workflow.create`` refuses a mix. A member that
was skipped, for example by ``stageEnabled``, has not decided the choice and leaves it open for the
others.

When a member of a group that nobody won is restarted, or run again by a jump, its new result decides the
choice. It wins if it completes, and the group fails again if it does not. After a member has won, a
restarted loser is pruned again. The winner keeps its win while a restart runs it again, and a sibling that
is still running cannot take it. If the winner fails, is skipped or is canceled in that run, nobody has won.

.. code-block:: python

    StageExecution(ref_id="await_signal", type="wait_signal",
                   deferred_choice_group="approval",
                   context={"deferredChoiceClaim": "on_complete"}),
    StageExecution(ref_id="escalate", type="timer",
                   deferred_choice_group="approval",
                   context={"deferredChoiceClaim": "on_complete", "duration_seconds": 3600}),

Milestone Gating (WCP-18)
~~~~~~~~~~~~~~~~~~~~~~~~~~~

A gated stage starts only while its milestone stage is in the required status. If the milestone
has already passed, the gated stage is skipped:

.. code-block:: python

    # Route change is only allowed while the ticket is RUNNING (not yet issued)
    StageExecution(
        ref_id="route_change",
        milestone_ref_id="issue_ticket",
        milestone_status="RUNNING",
        ...
    ),

When the gated stage is ready before its milestone, it stays ``NOT_STARTED``. The engine looks at
the gate again when the milestone starts and when it completes, and also every
``STABILIZE_HANDLER_RETRY_DELAY_S`` seconds (15 by default). A milestone that sits behind a halted
stage can no longer be reached, and the gated stage is then skipped.

Gated stages can also wait for each other. If ``g1`` and ``g2`` both wait for a join that starts after
either of them, neither gate can open. When nothing else in the workflow can run, the engine starts the
gated stage and logs a warning that names the milestone. Up to 0.41.0 such a workflow stayed ``RUNNING``.

When a stage fails and the workflow is about to end as ``TERMINAL``, a gated stage is not skipped and stays
``NOT_STARTED``. The same holds when the milestone is an N-of-M join, or sits behind one, that will fail
because too few branches are left. After a restart of the failed stage it starts when its milestone is
reached. A gated stage that was skipped before the restart stays skipped. Restart it as well if you want
it to run.

``Workflow.create`` raises ``ValueError`` for a ``milestone_status`` that is not a status name, for a
``milestone_ref_id`` that names no stage of the workflow, and for a milestone that cannot be reached
before the stage it gates has run. Up to 0.41.0 a stage with an unknown ``milestone_ref_id`` was skipped. Up to 0.40.0 a stage whose
milestone had not started yet was started at once.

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

A stage that finds the mutex held is queued again and checked every
``STABILIZE_HANDLER_RETRY_DELAY_S`` seconds (15 by default). From 0.39.0 it does
not wait for that check when the holder completes SUCCEEDED, FAILED_CONTINUE or
SKIPPED: the engine brings its queued start forward in a transaction that follows
the holder's commit. After a holder that ends TERMINAL, CANCELED or STOPPED the
blocked stage is looked at on its next check, and it starts only if the workflow is
still running.

A multi-merge stage holds its mutex while it runs. Between two runs another stage can take it.

A mutex admits one stage. To admit N stages at a time, give them a
``concurrency_key`` (see `Stage Concurrency Limits`_).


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

The other branches go on, and the stages behind a canceled one stay ``NOT_STARTED``. A jump that a stage
asked for before it was canceled is ignored. The same holds when a parent of the stage was canceled. A cancel
that is still waiting in the queue also wins over the jump, and a jump that resets another stage of the region
does not lose the cancel of that stage. Up to 0.42.0 the jump deleted a waiting cancel, and the stage ran on.

The workflow ends ``SUCCEEDED`` when the rest of it ran to its end: no stage outside the region stayed
``NOT_STARTED`` because of a canceled one, and at least one stage that no other stage waits for ended
``SUCCEEDED`` or ``FAILED_CONTINUE``. In every other case it ends ``CANCELED``. Up to 0.42.0 it ended
``CANCELED`` whenever a stage of the region had been canceled. Read the status of the stages when you need to
know whether a region was canceled.

The stages of a region are canceled one after the other, and with several workers the workflow can end between
two of them. A stage of the region that waits behind a halted one then counts as canceled already, and the
workflow ends the same way in whatever order the cancels are handled.

A ``CancelRegion`` that is handled after the workflow has ended leaves the status of the workflow as it is.
Stages of the region that never started become ``CANCELED``.

When a Branch Halts
~~~~~~~~~~~~~~~~~~~

A stage that ends ``TERMINAL`` ends the workflow as ``TERMINAL``, and the stages that still run are
canceled. The context of the stage can change that:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Context of the stage
     - After a failure
   * - ``continuePipelineOnFailure: True``
     - The stage ends ``FAILED_CONTINUE``, and the stages behind it run.
   * - ``failPipeline: False``
     - The stage ends ``STOPPED``. The stages behind it do not run, and the other branches do.
   * - ``failPipeline: False`` and ``completeOtherBranchesThenFail: True``
     - As above, and the workflow ends ``TERMINAL`` after the other branches.

A workflow with a ``STOPPED`` or ``CANCELED`` stage ends when no other stage can run. A branch that is
suspended, paused or buffered counts as one that can. A join that waits for a stage behind the halted
one does not. The result is ``CANCELED`` if a stage was canceled and ``SUCCEEDED`` otherwise, unless a
``STOPPED`` stage has ``completeOtherBranchesThenFail``. `Cancel Region (WCP-25)`_ describes when a workflow
with a canceled region ends ``SUCCEEDED``.

Up to 0.40.0 such a join kept the workflow ``RUNNING`` when the last branch to complete led into it. A
``STOPPED`` stage ended the workflow while another branch was suspended.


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
and ``stage.context["_signal_data"]``. Both keys are removed when the next task of the stage starts.
Two approval tasks in one stage therefore need two signals. Up to 0.40.0 the second one read the
first one's signal. A later task that needs the data should take it from an output of the task that
received it.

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
    to the dead-letter queue with reason ``signal_buffer_full``, where it can be
    inspected and replayed. When the stage has consumed one signal, the buffer
    takes another. The limit also holds for signals that arrive at the same
    moment on several workers. Up to 0.41.0 such signals could pass it.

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
The target stage is reset to ``NOT_STARTED``, except when the jump goes forward to a stage that
has already started (see Dynamic Routing). A stage may jump 10 times by default,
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

A body stage that names requisites among the other body stages keeps them, and the body can hold
parallel branches. A body stage without one follows the stage before it in the list. Up to 0.40.0
the builder replaced the requisites by a chain.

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

**Working through a list.** Move a position and leave the list as it is:

.. code-block:: python

    class ProcessItem(Task):
        def execute(self, stage):
            position = stage.context["position"]
            handle(stage.context["items"][position])
            return TaskResult.success(outputs={"position": position + 1})

    stages = LoopBuilder.while_loop(
        condition="position < total",
        body_stages=[process_item],
        context={"items": items, "position": 0, "total": len(items)},
    )

A body that returns ``{"items": items[1:]}`` does not shorten the list. The outputs of the condition
and of the body are merged, and the merge joins lists (see :doc:`data_flow`). A loop that waits for
such a list to become empty ends at ``max_iterations``.

**The condition's identifiers must exist.** A condition naming something nothing
publishes fails the stage and names the identifier, rather than evaluating to
``False`` and spinning silently to the bound. In the ``repeat_until`` example
above, the body must publish ``tests_passed``.

**Reaching max_iterations** exits the loop and lets the workflow continue past
it, carrying ``loop_exhausted: True`` downstream and recording
``FAILED_CONTINUE`` on the loop's terminating stage. The workflow carries on, and a
stage behind the loop can branch on ``loop_exhausted``. The body runs at most
``max_iterations`` times in both kinds of loop. Up to 0.40.0 a ``repeat_until`` loop ran it once
more. ``max_iterations=0`` sets no limit, and the loop then ends only by its condition.

``max_iterations`` is the only limit on a loop made by ``LoopBuilder``. Each pass is a jump that
starts the jump count again, and ``_max_jumps`` does not end such a loop. The log line of a pass
reads ``loop iteration 3, bounded by max_iterations``.

**Nested loops.** On each pass of the outer loop the inner loop starts with its full
``max_iterations`` and with the ``context`` its builder was given. ``loop_iteration`` in a condition
is the count of that loop in its current pass. Up to 0.40.0 the inner loop overwrote the count of
the outer one, and a nest of two loops could run without end.

A body stage that skips itself through ``stageEnabled`` or fails with ``continueOnFailure`` does not
end the loop.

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

``_recursion_depth`` in the workflow context counts how deep a workflow is nested. The default
maximum is 10. ``_max_recursion_depth`` in the context of the workflow or of the stage changes it, and
the lower value applies where both have one. Running the same stage again in a loop does not add to it.

The task returns ``sub_workflow_id``, ``sub_workflow_status`` and ``sub_workflow_outputs``.
``sub_workflow_outputs`` holds the outputs of the child's stages, merged in the order the stages
ran, and the keys of an ``outputs`` map in the child's context when it has one. Up to 0.40.0 it
held only that map and was empty for most children.

The ``stages``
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

Limiting how many instances run at once
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Without a limit, all instances start when the parent completes. ``max_concurrency``
(0.39.0) starts that many and holds the others until a slot frees:

.. code-block:: python

    # 18 pages, 6 fetched at a time
    instance_stages = MultiInstanceBuilder.create_fixed(
        parent_stage=parent,
        count=18,
        instance_type="fetch",
        max_concurrency=6,
    )

``create_fixed``, ``create_from_context``, ``create_from_collection`` and
``create_dynamic`` all take it, and 0 (the default) means no limit. Each instance
carries ``concurrency_key="mi:<parent ref_id>"`` and the limit, and so does an
instance added later with ``add_multi_instance`` or ``AddMultiInstance``. The rules
are those of `Stage Concurrency Limits`_. The join waits for the instances that
have not started yet as it does for the running ones.

Runtime Count from Context (WCP-14)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The stage finds out while it runs how many instances there will be:

.. code-block:: python

    parent = StageExecution(ref_id="review", type="review", name="Review", ...)

    stages = MultiInstanceBuilder.create_from_context(
        parent_stage=parent,
        count_key="num_reviewers",
        instance_type="ask_reviewer",
    )
    # A task of "review" returns TaskResult.success(outputs={"num_reviewers": 4})

``create_from_context`` returns the join stage, ``review_mi_join`` here. When the parent completes, the
engine reads ``num_reviewers`` from its outputs, or from its context, which also holds the outputs of the
stages before it. It stores that many instances and starts them in the same transaction. The join waits for
all of them, or for ``join_threshold`` of them. With a count of 0 the join runs at once.

The parent ends ``TERMINAL`` with an error that names the key when the key is missing, when the value is not
a whole number of 0 or more, and when it is above 10,000. The instances have no tasks of their own. The
``StageDefinitionBuilder`` that is registered for ``instance_type`` builds them, as for `Dynamic Instances
(WCP-15)`_. A restarted parent does not create a second set, and a jump back to the parent creates the
instances of the new pass.

If the context of the parent has the key already when the workflow is built, the instances are created
then, and they are returned together with the join.

Up to 0.41.0 the count was only read when the workflow was built. Without the key no instance was created,
and nothing reported it.

Collection-Based Instances
~~~~~~~~~~~~~~~~~~~~~~~~~~~

``create_from_collection`` creates one instance for each entry of a list and puts the entry into the
context of its instance:

.. code-block:: python

    parent = StageExecution(ref_id="list_files", type="list_files", name="List files", ...)

    stages = MultiInstanceBuilder.create_from_collection(
        parent_stage=parent,
        collection_key="files",
        instance_type="convert",
        item_context_key="file",
    )

The list is read when the parent completes, or when the workflow is built if the context of the parent has
it by then. The rules are those of `Runtime Count from Context (WCP-14)`_.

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

An added instance starts when it is added, provided that the parent has started. It also starts
while the parent is ``SUSPENDED`` or ``PAUSED``, and a parent can therefore wait for the instances it
has added. Up to 0.40.0 an instance whose parent was suspended or paused started only when the
parent had completed. The parent has not finished when an added instance starts, and its final
outputs are not available to that instance. Pass what the instance needs in its context. An instance
added before the parent has started runs when the parent completes.

An initial instance starts when the parent completes, as the instances of ``create_fixed`` do.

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

The initial instances of ``plan`` are ``plan_instance_0``, ``plan_instance_1`` and so on, and added instances
continue the numbers. After two initial instances the first added one is ``plan_instance_2``. Without initial
instances the first added one is ``plan_instance_1``. Up to 0.42.0 one number was left out after initial
instances. Use the ``ref_id`` of the instance that ``add_multi_instance`` returns and do not build the name.

Dynamic instances inside a loop
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When a jump goes back to the parent, or to a stage before it, the parent runs again and adds
the instances of the new pass. The instances it added in an earlier pass do not run again. The
jump detaches them in its own transaction:

* The stage row stays, with its status, outputs, times and tasks.
* Its requisites are emptied, and it is removed from the requisites of the join and of the
  other stages the jump resets.
* Its context gets ``_mi_detached`` set to true.

An instance of an earlier pass that has not completed when the jump is applied ends SKIPPED,
whether it was waiting, running, paused or suspended. Its queued messages are removed, and a
result its task returns afterwards is discarded. An instance that issued the jump itself ends
SUCCEEDED. A detached instance holds no ``max_concurrency`` slot.

The join then waits for the parent, the initial instances and the instances of the current
pass, and a stage after the join receives the outputs of the current pass only. Instance
numbers keep counting across passes. A parent ``plan`` that adds six instances per pass adds
``plan_instance_7`` to ``plan_instance_12`` in its second pass.

Instances built with the workflow, by ``create_fixed`` or by ``initial_count``, are reset by
the jump and run once in each pass.

Until 0.39.0 a jump reset the added instances of the earlier passes as well, and each ran again
in every later pass. Four passes that each added six instances executed 60 instances.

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
is accepted for compatibility and refused when set. Without ``max_concurrency``
every instance is dispatched when the parent completes, and by the time the
threshold is reached the remaining instances are already running. With
``max_concurrency`` some of them may still be waiting for a slot; they start and
finish after the join as well. The parameter is deprecated and is removed in 2.0.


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

``graph.append(stage)`` adds a stage that waits for the one appended before it, and ``graph.add(stage)`` adds one that waits for
nothing. Up to 0.40.0 the second ``append`` on a graph raised ``ValueError``.

A stage that is entered again by a jump, a loop or ``Orchestrator.restart()`` runs the before-stages and after-stages it already
has, and their own synthetic stages, once more. ``before_stages()`` is not called a second time. On-failure stages of the earlier
run are removed. Up to 0.40.0 each pass planned the before-stages again: with a fixed ``ref_id`` the workflow stopped there, and
without one the second pass ran the setup twice and the third pass three times.

Stage Concurrency Limits
------------------------

Stages of one workflow that share a ``concurrency_key`` run at most
``concurrency_limit`` at a time (0.39.0).

.. code-block:: python

    stages = [
        StageExecution(
            ref_id=f"fetch_{i}",
            type="fetch",
            name=f"Fetch {i}",
            concurrency_key="crawler",
            concurrency_limit=6,
            tasks=[...],
        )
        for i in range(18)
    ]

A stage holds a slot while it is RUNNING, PAUSED, SUSPENDED or REDIRECT. The
engine counts the holders from the stage rows inside the transaction that starts a
stage, under a lock for that workflow and key. When six stages hold a slot, the
seventh stays NOT_STARTED with ``_concurrency_waiting_since`` (milliseconds since
the epoch) in its context. It has no ``start_time``, and its ``stageTimeoutMs``
budget has not begun.

When a holder leaves its slot, the engine starts the stages that have waited
longest, as many as there are free slots, in a transaction that follows the
holder's commit. A holder leaves its slot by completing with any status, by being
reset to NOT_STARTED by a jump, or by being removed. Two cases start nothing:

* a holder that ends TERMINAL fails the workflow, and the stages that waited stay
  NOT_STARTED;
* when the workflow is canceled, the stages that waited are CANCELED without
  starting.

A stage can lose its readiness while it waits, for example when a stage it requires is canceled or
restarted. It then leaves the line and the slot goes to the next stage. When the stage it requires has
completed again, it joins the line at the end.

Each waiting stage also keeps one queued ``StartStage`` that looks at the slots
again. Its delay starts at ``STABILIZE_HANDLER_RETRY_DELAY_S`` (15 s), grows to the
time the stage has waited, and stops at ``STABILIZE_STAGE_SLOT_RECHECK_MAX_S``
(300 s). This check starts a stage whose wake was lost, for example when a worker
is killed between committing a completion and waking the next stage, or when a
0.38.0 worker handled the completion.

``Workflow`` construction raises ``ValueError`` for a key that is not a non-empty
string, a limit that is not an integer of 1 or more, a limit without a key, and
one key declared with two limits.

What the limit covers:

* **One workflow.** Two workflows that use the same key each have their own slots.
  To limit workflows, use ``limitConcurrent`` below. To limit how many tasks of one
  type a process executes, use a bulkhead (see :doc:`resilience`).
* **Synthetic stages are outside it.** A before or after stage does not take the
  key of its parent. Give it a key of its own if it needs one.
* **SQLite and PostgreSQL stores.** A store class of your own that does not
  implement ``count_slot_holders`` logs one warning and starts keyed stages
  without a limit.
* **Every processor on 0.39.0.** A 0.38.0 worker on the same queue starts a keyed
  stage whatever the count. Upgrade every processor before a workflow relies on
  the limit.

The two fields are stored in the stage context as ``_concurrency_key`` and
``_concurrency_limit``. No schema change is needed.

Where to draw a stage
~~~~~~~~~~~~~~~~~~~~~

A stage is the unit the engine shows, retries and cancels. A one-stage workflow
costs 7 queue messages and up to 73 SQL statements on PostgreSQL, and each further
stage up to 57 (``tests/test_query_budget.py``). Make a stage of each piece of work
you want to see, retry or cancel on its own, such as one page fetched or one file
converted. Calls that take under about 100 ms and belong to one result, for example
thirty probes made for a single tool call, stay inside one task's ``execute()``.

Workflow Concurrency Limits
---------------------------

Limit concurrent executions for a specific pipeline configuration.

.. code-block:: python

    config = {
        "limitConcurrent": True,
        "maxConcurrentExecutions": 5,
        "keepWaitingPipelines": True
    }

If the limit is reached, new executions enter ``BUFFERED`` state and are started automatically when slots free up.
In Python the fields are ``is_limit_concurrent``, ``max_concurrent_executions`` and ``keep_waiting_pipelines``
of ``Workflow``, and ``pipeline_config_id`` names the executions that share the limit.

An execution holds its slot from its start to its end, also while it is paused. Up to 0.41.0 a paused
execution gave its slot away, and more than the limit ran after it was continued. An execution that is
paused or canceled while it waits holds none.

The waiting executions start in the order of their ids. An id begins with the time at which the execution
was created.
Finding the next one costs the same whether ten or a thousand are waiting. Up to 0.41.0 each freed slot
loaded all waiting executions. Executions with the same ``pipeline_config_id`` on different queue tables
share the limit. A slot goes to a waiting execution on the queue table where it was freed, and to one on
another table when there is none.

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

The target stage is reset to ``NOT_STARTED`` and re-executed with the merged context. A jump forward to a
stage that has already started is the exception, and `Jumping to a stage that has started`_ describes it.

The target starts at once and does not wait for its upstreams.

If the jumping stage, a parent of it, or its workflow is canceled before the jump is carried out, the jump is
ignored. Up to 0.41.0 it ran the target again, and with it a stage whose region had been canceled.

A jump back also resets the stages on the paths between the target and the jumping stage, joins
included. A stage behind them is reset when all of its upstreams run again. A join beside the path that also
has an upstream outside the loop keeps the result of the earlier pass, and so does what follows it.

A discriminator, an N-of-M join or a multi-merge on such a path can also have an upstream outside it, which
completed before the jump. The join then waits until an upstream on the path completes again. If none can,
for example because the branch was stopped or canceled, the join runs with what had reached it before the
jump. Up to 0.41.0 such a workflow stood still until its retries ran out and then ended ``TERMINAL``, and a
recovery sweep started a discriminator or an N-of-M join before the branch had run again.

A jump forward marks the stages it passes over as ``SKIPPED`` and the jumping stage as
``SUCCEEDED``. A stage beside the jump path that was waiting for one of them is then evaluated. Up
to 0.40.0 such a stage, for example a join behind the jumping stage, stayed ``NOT_STARTED`` and the
workflow did not end.

A join on the way to the target is passed over too when only the target waits for it, even if it has further
branches beside the jump. Those branches run to their end, and the join does not run after them. Up to 0.42.0
it ran after the target. A multi-merge on the way that has already fired finishes that run and does not fire
again.

Jumping to a stage that has started
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Another branch can reach a stage before a jump forward to it arrives, for example through a discriminator or
through a jump of its own. The jump then arrives late, like the last branch of a discriminator:

- The target goes on, or keeps the result that it has, and the stages behind it do not run again. A target that
  was ``SKIPPED`` stays so.
- The jumping stage ends ``SUCCEEDED``, and the stages that waited only for it start or are ``SKIPPED`` as after
  any jump forward.
- The context and the outputs of the jump are not given to the target. The entry in the ``_jump_history`` of the
  jumping stage names the keys of the context and has ``target_had_started``. No ``jump.executed`` event is
  recorded.

Up to 0.42.0 the target and the stages behind it ran a second time, and a target that was running was interrupted
and started over.

A target runs again in three cases:

- The jump goes back, as in a loop.
- The target is neither before nor behind the jumping stage in the graph.
- The jumping stage, or a stage before it, was restarted, the jumping stage ran after that, and the target had
  started before. A target that is still running from before the restart is started over. For a stage that a
  worker with 0.42.0 or earlier restarted, the time of the restart is not known, and it has to be restarted once
  more.

Jumping out of a before-stage, an after-stage or an on-failure stage
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A synthetic stage can jump to another synthetic stage of its parent, and the parent does not notice. When it jumps
to any other stage, the parent makes that jump:

- A jump back to the parent, or to a stage before it, runs the parent again with its before-stages and
  after-stages. An on-failure stage is removed and is planned again when the next run fails.
- With a jump forward or to another path, the parent ends ``SUCCEEDED``. It ends ``FAILED_CONTINUE`` when one of its
  tasks had failed and an on-failure stage jumps. Its tasks that have not started do not run, and its other
  synthetic stages that have not ended are ``SKIPPED``.
- The jump is counted on the parent.

The jump is ignored when the parent, or a parent of it, has been canceled or has ended. When two synthetic stages of
one parent jump out of it, the first jump is carried out.

A failure decides over a jump. When another synthetic stage of the same parent has failed before the jump is carried
out, the parent ends by that failure, the target does not run, and the jumping stage ends ``CANCELED``. For an
on-failure stage only the failure of another on-failure stage counts.

Up to 0.42.0 the parent stayed ``RUNNING`` after such a jump until a recovery sweep moved it on. A before-stage or
after-stage that had jumped back to a stage before its parent did not run in the next pass.

Jump Count Limiting
~~~~~~~~~~~~~~~~~~~

To prevent infinite loops, jump count is tracked and limited:

- Default maximum: 10 jumps, counted on the stage that jumps. The count is kept in that
  stage's ``_jump_count`` and copied to the target, so two stages that jump independently
  each have their own count. It is not one counter for the execution.
- Configurable via ``_max_jumps`` in the execution context, or in the jumping stage's
  context when the execution does not set it
- A jump issued by an instance that was added at run time, back to its parent or to a stage
  before it, is counted on the parent in ``_mi_instance_jumps``. Each pass adds new instances,
  and a count kept on the instance would start at zero every time.
- A jump of a synthetic stage out of its parent is counted on the parent, together with the jumps of the
  parent's own tasks. Up to 0.42.0 an on-failure stage that always jumped back had no limit.
- ``_jump_history`` in the stage context holds the last 100 jumps, for debugging
- Loops made by ``LoopBuilder`` are limited by ``max_iterations`` and not by ``_max_jumps``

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

The ``context_update`` dict is merged into ``stage.context`` before the retry, and the task can go on from the last value it stored.

``retry_after`` is a number of seconds up to one year. Zero, a negative number, infinity and NaN are
ignored, and the engine's own backoff applies. A ``context_update`` that cannot be stored as JSON
ends the task with an error that names it.

Restarting a stage
~~~~~~~~~~~~~~~~~~

``Orchestrator.restart(execution, stage_id)`` runs a completed stage again. It resets the stage and its
synthetic children, and it returns a workflow that had ended to ``RUNNING``. A restart of a stage in
a canceled workflow is refused.

Stages behind the restarted one that are ``NOT_STARTED`` start when it completes. When the restart
reopens a workflow, the other stages that were ready to start when it ended start as well. Stages that have
completed keep their status and their outputs and do not run again. To run them on the new outputs,
restart them one after the other in the order of the graph, or let a task in the first of them use
``TaskResult.jump_to()``.

A stage that requires the restarted one waits for its new outputs. A stage further behind, whose own
upstreams have all completed, can start while the restarted stage is still running. It gets the outputs
of the last complete run, which the stage between them has used as well. The same applies to the stages
that a backward jump runs again and to a multi-merge stage between two firings. Up to 0.40.0 such a stage
started without these outputs.

A restarted stage does not start when a stage it requires has not run and cannot run any more. The
engine then logs a warning, and a workflow that the restart had reopened ends again. Restart the missing
upstream first.

A join that is restarted still leaves out the branches that a split did not choose. A stage that was
skipped because a split did not choose it runs when it is restarted.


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
   * - ``concurrency_key``
     - ``str``
     - ``None``
     - Group of stages in this workflow that share ``concurrency_limit`` slots
   * - ``concurrency_limit``
     - ``int``
     - ``0``
     - How many stages of the key hold a slot at once; 1 or more when a key is set
   * - ``cancel_region``
     - ``str``
     - ``None``
     - Named region for group cancellation


Flow Control in a Launcher Definition
-------------------------------------

``WorkflowLauncher`` reads workflows from dictionaries, for example from a JSON file. A stage names its
flow control in camelCase beside ``refId`` and ``requisiteStageRefIds``:

.. code-block:: python

    {
        "refId": "merge",
        "type": "deploy",
        "requisiteStageRefIds": ["eu", "us", "asia"],
        "joinType": "n_of_m",
        "joinThreshold": 2,
        "mutexKey": "production",
    }

The keys are ``joinType``, ``joinThreshold``, ``splitType``, ``splitConditions``, ``mutexKey``,
``concurrencyKey``, ``concurrencyLimit``, ``deferredChoiceGroup``, ``milestoneRefId``,
``milestoneStatus``, ``cancelRegion`` and ``outputReducers``. Each sets the ``StageExecution`` field of
the same name in snake_case. A join or split type may be written in any letter case, and an unknown one
raises ``ValueError``. Up to 0.40.0 the launcher put these keys into the stage context, where they had no
effect.

A ``context`` beside ``stages`` becomes the context of the workflow, for example ``{"_max_jumps": 5}``. Up to
0.41.0 it was dropped.

Key Files
---------

*   ``src/stabilize/stages/builder.py`` - StageDefinitionBuilder and factory
*   ``src/stabilize/dag/graph.py`` - StageGraphBuilder
*   ``src/stabilize/dag/readiness.py`` - Readiness evaluation with join type dispatch
*   ``src/stabilize/expressions.py`` - Safe expression evaluator for conditions
*   ``src/stabilize/models/stage/`` - JoinType, SplitType enums, all control-flow fields
*   ``src/stabilize/models/multi_instance.py`` - MultiInstanceConfig dataclass
*   ``src/stabilize/stages/multi_instance_builder.py`` - MultiInstanceBuilder
*   ``src/stabilize/stages/loop_builder.py`` - LoopBuilder for structured loops
*   ``src/stabilize/tasks/sub_workflow.py`` - SubWorkflowTask for recursion
*   ``src/stabilize/tasks/result.py`` - TaskResult with jump_to() and suspend()
*   ``src/stabilize/handlers/signal_stage.py`` - SignalStageHandler for triggers
*   ``src/stabilize/handlers/cancel_region.py`` - CancelRegionHandler
*   ``src/stabilize/handlers/add_multi_instance.py`` - AddMultiInstanceHandler
*   ``src/stabilize/handlers/continue_parent_stage.py`` - ContinueParentStageHandler
*   ``src/stabilize/handlers/jump_to_stage/`` - JumpToStageHandler for dynamic routing
*   ``src/stabilize/errors/`` - TransientError with context_update parameter
