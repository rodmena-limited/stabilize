Resilience
==========

This page describes what Stabilize does when something fails, and which settings change it. It covers
optimistic locking, deduplication, crash recovery, circuit breakers, bulkheads and configuration versioning.

Optimistic Locking
------------------

The database layer uses a ``version`` column to detect concurrent modifications. Every stage and task tracks its version, and updates include a version check:

.. code-block:: sql

    UPDATE stage_executions SET
        status = :status,
        version = version + 1
    WHERE id = :id AND version = :expected_version

From 0.37.0 the update writes the whole stage row: its requisites, join and split settings,
``mi_config`` and the other fields a stage is built with are stored along with its status, context and
outputs. Earlier releases wrote status, context, outputs and the three times, and a change to any other
field of a stored stage was dropped while ``store_stage`` returned normally.

If the ``WHERE`` clause fails (another process modified the row), a ``ConcurrencyError`` is raised:

.. code-block:: python

    from stabilize.errors import ConcurrencyError

    try:
        repository.store_stage(stage)
    except ConcurrencyError:
        # Another process modified this stage
        # Handle accordingly (retry, ignore, or fail)
        pass

Phase-Aware Optimistic Locking
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For stronger guarantees, Stabilize supports phase-aware locking via ``expected_phase``:

.. code-block:: python

    # Update only if stage is still RUNNING
    repository.store_stage(
        stage,
        expected_phase="RUNNING"
    )

This prevents state transitions from stale handlers. The ``phase_version`` property combines status and version:

.. code-block:: python

    stage = get_stage(stage_id)
    phase, version = stage.phase_version  # ("RUNNING", 3)

State Snapshots
~~~~~~~~~~~~~~~

For read-only access to state, use frozen snapshots:

.. code-block:: python

    from stabilize.models.snapshot import StageStateSnapshot

    # Get immutable copy
    snapshot = stage.state_snapshot()

    # snapshot.status, snapshot.version, snapshot.context, snapshot.outputs
    # All are read-only

StartStage Race Condition
~~~~~~~~~~~~~~~~~~~~~~~~~

A common race condition occurs when multiple upstream stages complete simultaneously and all try to start the same downstream stage:

.. code-block:: text

        A         B
         \       /
          \     /
           \   /
             C    <- Both A and B complete, both send StartStage for C

Each ``StartStage`` first claims the stage. The claim is a write that succeeds only while the row
still has the version and the status the handler read. The handler that loses gets a
``ConcurrencyError``, reads the row again and decides again:

* the stage is ``NOT_STARTED``: something else changed the row, such as a signal or a dying worker's
  last write, and the handler repeats its claim;
* the stage is ``RUNNING`` under the claim of another message: the handler leaves it to that message;
* the stage is ``RUNNING`` under a claim of this same message, left by a worker that stopped while it
  was planning: the handler plans the stage again.

The number of attempts and the delays between them come from ``concurrency_max_retries`` and the
settings beside it. When they are used up, the message is delivered again later. Up to 0.40.0 a
conflict on the row counted as "another handler has started it" and the message was acknowledged. A
stage whose row had been changed by anything else then never started.

``build_tasks`` of a ``StageDefinitionBuilder`` can therefore be called more than once for a stage.

Atomic Deduplication
--------------------

The engine records a message as processed in the transaction that writes its state changes. A message that is delivered again finds this record and changes nothing, so its state transitions are applied once. This covers the state in the database. The side effects of a task are outside the transaction and can repeat, as :doc:`stability` describes.

Each message has a unique ``message_id``, and processed messages are tracked in the ``processed_messages`` table:

.. code-block:: python

    with repository.transaction(queue) as txn:
        txn.store_stage(stage)
        txn.mark_message_processed(
            message_id=message.message_id,
            handler_type="StartStage",
            execution_id=message.execution_id,
        )
        txn.push_message(next_message)

If the transaction rolls back, the message is not marked as processed and will be retried.

Bloom Filter Deduplication
~~~~~~~~~~~~~~~~~~~~~~~~~~

For high-throughput scenarios, Stabilize uses a probabilistic bloom filter as a first-pass deduplication check:

.. code-block:: python

    from stabilize.queue.dedup import BloomDeduplicator, get_deduplicator

    # Get the global deduplicator (singleton)
    dedup = get_deduplicator(
        expected_items=100_000,
        false_positive_rate=0.001
    )

    # Check if message might have been seen
    if dedup.maybe_seen(message_id):
        # Possible duplicate - fall back to DB check
        if db.is_message_processed(message_id):
            return  # Skip duplicate

    # Process message...

    # Mark as seen for future fast-path checks
    dedup.mark_seen(message_id)

What the filter tells you:

*   "Not seen" means that this process has not marked the message since the filter was last reset. Another
    process may have handled it, which the database knows.
*   "Maybe seen" is wrong for about 0.1% of new messages with these settings, and costs one database lookup.
*   It may be used from several threads.

Monitor filter health:

.. code-block:: python

    dedup.fill_ratio        # 0.0 to 1.0 (reset when > 0.7)
    dedup.items_added       # Count of items marked
    dedup.size_bytes        # Memory usage
    dedup.should_reset()    # True if filter is getting full

Circuit Breakers
----------------

Stabilize keeps one circuit breaker for each workflow and task type, built on
``resilient-circuit``. A breaker looks at the last ``circuit_window`` calls of that
task type in that workflow, 10 by default. It opens when the share of them that
failed reaches ``circuit_failure_threshold``, one half by default, and it then
refuses calls of that type for that workflow for ``circuit_cooldown_seconds`` (30).

.. code-block:: python

    from fractions import Fraction

    from stabilize.resilience.circuits import WorkflowCircuitFactory
    from stabilize.resilience.config import ResilienceConfig

    config = ResilienceConfig(
        circuit_failure_threshold=Fraction(1, 2),  # half of the calls in the window
        circuit_window=10,                         # the last 10 calls
        circuit_cooldown_seconds=30.0,
    )

    factory = WorkflowCircuitFactory(config)
    circuit = factory.get_circuit("workflow_123", "http")

``STABILIZE_CIRCUIT_FAILURE_THRESHOLD`` (0.0 to 1.0, read in tenths),
``STABILIZE_CIRCUIT_WINDOW`` and ``STABILIZE_CIRCUIT_COOLDOWN_SECONDS`` set the same
three values for ``ResilienceConfig.from_env()``. A window that is not an integer
of 1 or more raises ``ValueError``.

What a breaker counts:

* A call is a failure when the task raises an error that is not transient. A
  ``TransientError`` is retried by the engine and is not counted as a failure.
* A task that got no bulkhead slot was not called, and from 0.39.0 it is not
  counted (see `When a bulkhead is full`_).
* The breaker opens only after ``circuit_window`` calls. A workflow that makes
  fewer calls of a task type than the window keeps that breaker closed.
* A threshold that is not a whole number of failures rounds up. One third of 10
  calls opens the breaker at 4 failures.

While a breaker is open, a ``RunTask`` of that type for that workflow raises a
``TransientError`` whose message starts with ``Circuit breaker open``. The engine
queues it again 30 s later, and the delivery spends one of the task's attempts.

After the cooldown the next call decides. If it succeeds the breaker closes and
starts a new window. If it fails the breaker opens for another cooldown.

Breaker state is shared between processes when ``MG_DATABASE_URL`` names a
PostgreSQL database, and is kept per process otherwise. The worker reads this variable from
its environment and does not look at the DSN its store was given. The state lives in the table
``rc_circuit_breakers``, which ``resilient-circuit-cli pg-setup`` creates. This command reads the URL from
``RC_DB_DSN``, and ``mg-up`` prints the command when the table is missing. Without the table
the engine logs an error for each processor it builds and keeps the state per process.

A breaker is stored from its first failure on, under the workflow id, the task type and, from 0.42.0 in
tenancy mode, the tenant. When the workflow completes, the engine deletes its rows. A row can remain when a worker reports a failure
after another worker has completed the workflow. Rows of completed workflows are no longer read, and
you can delete them by ``updated_at`` at any time.

``MG_DATABASE_URL`` is also the variable ``mg-up`` reads, and in many projects it names the owner of
the schema. If your workers have it in their environment and should not use it, unset it for them or
give the processor a factory of its own:

.. code-block:: python

    config = dataclasses.replace(ResilienceConfig.from_env(), database_url=None)
    processor = QueueProcessor(
        queue, store=store, task_registry=registry, circuit_factory=WorkflowCircuitFactory(config)
    )

.. note::

   Up to 0.40.0 the workflow id was not part of the key, and all workflows of a process shared one
   breaker for each task type. With ``MG_DATABASE_URL`` set, all workers and tenants shared it. Ten
   calls with five failures in one workflow stopped the task type for everybody.

   Before 0.39.0 the window followed the reduced fraction. The default 5/10 was
   read as 1/2. A breaker opened at one failure in the last two calls. After
   the cooldown it took two calls to decide, and the second ran even when the first
   had failed.

Bulkheads
---------

Bulkheads isolate task types (e.g., HTTP vs Shell) to prevent resource exhaustion in one area from affecting others. Each task type has its own thread pool with independent limits.

.. code-block:: python

    from stabilize.resilience.bulkheads import TaskBulkheadManager
    from stabilize.resilience.config import ResilienceConfig

    config = ResilienceConfig()
    manager = TaskBulkheadManager(config)

    # Execute with bulkhead isolation
    result = manager.execute_with_timeout(
        task_type="http",
        func=make_request,
        url=api_url,
        timeout=30.0
    )

    if result.success:
        response = result.result
    else:
        handle_error(result.error)

Default bulkhead limits per task type:

.. list-table::
   :header-rows: 1

   * - Task Type
     - Max Concurrent
     - Max Queue Size
   * - shell
     - 5
     - 20
   * - python
     - 3
     - 20
   * - http
     - 10
     - 20
   * - docker
     - 3
     - 20
   * - ssh
     - 5
     - 20

A task type that is not in the table, which includes your own ``Task`` classes,
shares the default bulkhead of 5 concurrent and 20 queued.

Customize via environment variables:

.. code-block:: bash

    export STABILIZE_BULKHEAD_HTTP_MAX_CONCURRENT=20
    export STABILIZE_BULKHEAD_SHELL_MAX_CONCURRENT=10
    export STABILIZE_BULKHEAD_FETCH_PAGE_MAX_CONCURRENT=6   # a task type of your own
    export STABILIZE_BULKHEAD_DEFAULT_MAX_CONCURRENT=12     # the shared default bulkhead

From 0.39.0 ``STABILIZE_BULKHEAD_<TYPE>_MAX_CONCURRENT`` works for any task type,
and a type named this way gets a bulkhead of its own. ``<TYPE>`` is the task type
in upper case with each character outside A-Z and 0-9 replaced by ``_``, and a
bulkhead name matches a task type the same way: ``fetch-page`` and ``fetch_page``
both use ``STABILIZE_BULKHEAD_FETCH_PAGE_MAX_CONCURRENT``. A value that is not an
integer of 1 or more makes ``ResilienceConfig.from_env()`` raise ``ValueError``
naming the variable.

In code, name the bulkheads and the default:

.. code-block:: python

    from stabilize.resilience.config import BulkheadConfig, ResilienceConfig

    config = ResilienceConfig(
        bulkheads=(("fetch_page", BulkheadConfig(max_concurrent=6, max_queue_size=20)),),
        default_bulkhead=BulkheadConfig(max_concurrent=12, max_queue_size=40),
    )

A bulkhead belongs to one process. Three processors with a limit of 6 execute up
to 18 tasks of that type between them. To cap a group of stages across processors,
use ``concurrency_limit`` (see :doc:`flow_control`).

When a bulkhead is full
~~~~~~~~~~~~~~~~~~~~~~~

From 0.39.0 a task that waits for a slot loses neither time, attempts nor a worker:

* **The task timeout counts from the moment the task function starts.** A task
  that waits 40 s for a slot and then runs 2 s of a 3 s timeout succeeds. In 0.38.0
  the timeout ran from submission.
* **The processor leaves the work in the queue.** While a bulkhead has no free
  slot, a ``QueueProcessor`` claims no ``RunTask`` of its task types and keeps
  claiming other messages. A ``RunTask`` that reaches a worker when no slot is free
  is released with its delivery attempt restored. A freed slot wakes the poll loop.
* **A refusal spends no attempt.** When a task still cannot get a slot, its
  ``RunTask`` is queued again 5 s later with ``retry_count`` unchanged and no retry
  event. This covers a bulkhead whose queue is full, a wait longer than
  ``STABILIZE_BULKHEAD_WAIT_S`` (30 s) in a worker, and a call cancelled by shutdown
  before it started. The circuit breaker counts none of these as a failure or a
  success.

``stageTimeoutMs`` is still the stage's budget from the moment the stage starts,
and it is checked when the ``RunTask`` is delivered. A stage that is ``SUSPENDED`` receives
no ``RunTask``, and its budget is checked when a signal or a wake resumes it. Use
``TaskResult.suspend(wake_after=...)`` to bound the wait itself. The time a RUNNING stage waits
for a bulkhead slot counts toward it. A stage held back by ``concurrency_limit`` is
NOT_STARTED and its budget has not begun.

A task that raises ``BulkheadCapacityError`` itself is treated like any
``TransientError`` and spends an attempt.

The engine records ``task_bulkhead_wait_seconds`` for each execution, tagged with
``task_type`` and ``bulkhead``, and logs a wait above 1 s at INFO with the
bulkhead's name and limit.

``STABILIZE_PROCESSOR_BULKHEAD_AWARE_CLAIM=0`` (or
``QueueProcessorConfig(bulkhead_aware_claim=False)``) restores 0.38.0 claiming: a
task then waits for its slot inside a worker thread. A queue class of your own
keeps 0.38.0 claiming until it sets ``skips_task_types = True`` and accepts
``poll_many(limit, skip=...)``.

Monitor bulkhead health:

.. code-block:: python

    stats = manager.get_all_stats()
    # {'shell': {'active': 2, 'queued': 0, ...}, 'http': {...}}

Finalizers and Cleanup
----------------------

Tasks can register cleanup callbacks (finalizers) that execute when a stage enters a terminal state:

.. code-block:: python

    from stabilize.tasks.interface import Task
    from stabilize.finalizers import get_finalizer_registry

    class MyTask(Task):
        def execute(self, stage):
            # Register cleanup
            registry = get_finalizer_registry()
            registry.register(
                stage.id,
                "cleanup_temp_files",
                lambda: cleanup_temp_files(stage)
            )

            # Do work...
            return TaskResult.success()

        def on_cleanup(self, stage):
            """Called automatically on terminal state."""
            cleanup_resources(stage)

Finalizers are:

*   **Run when the stage reaches a terminal state** in the process that
    registered them, once per committed completion. The registry is held in
    memory: finalizers registered by a process that crashes are lost, so use
    ``on_cleanup`` (resolved from the task registry on every worker) for
    clean-up that must survive a restart.
*   **Timeout-protected**: Each finalizer has a 30s timeout
*   **Logged**: Results are tracked for debugging

View pending finalizers:

.. code-block:: python

    registry = get_finalizer_registry()
    pending = registry.pending()  # List of stage IDs with pending cleanup

Configuration Versioning
------------------------

Stabilize configurations are immutable and versioned. This ensures consistent behavior and enables config drift detection.

All config classes are frozen dataclasses:

.. code-block:: python

    from stabilize.resilience.config import (
        ResilienceConfig,
        HandlerConfig,
        BulkheadConfig
    )

    # Configs are immutable
    config = HandlerConfig()
    config.max_workers = 20  # Raises FrozenInstanceError!

    # Each config has a fingerprint
    fingerprint = config.config_fingerprint()  # e.g., "a1b2c3d4e5f67890"

Workflow stores the config version used at start:

.. code-block:: python

    workflow = Workflow(
        application="my_app",
        name="pipeline",
        config_version=config.config_fingerprint()
    )

This enables:

*   **Drift detection**: Compare current vs. stored config
*   **Reproducibility**: Know exact config used for any workflow
*   **Audit trails**: Track config changes over time

Load config from environment:

.. code-block:: python

    # Reads STABILIZE_* environment variables
    config = ResilienceConfig.from_env()

    # Or with custom values
    config = ResilienceConfig(
        database_url="postgresql://user:pass@host/db",
        circuit_failure_threshold=Fraction(3, 10),
        circuit_cooldown_seconds=60.0,
    )

Crash Recovery
--------------

A workflow moves on because a message in the queue names its next step. When that message is gone,
for example after a queue table was restored or cleaned, the workflow waits without end.
``WorkflowRecovery`` reads what the store records, works out which message is missing and pushes it:

.. code-block:: python

    from stabilize.recovery import WorkflowRecovery, recover_on_startup

    # At application startup
    recovery = WorkflowRecovery(store, queue)
    results = recovery.recover_pending_workflows()

    # Or use the convenience function
    recover_on_startup(store, queue)

A killed worker needs no recovery on its own. Its message stays in the queue, and another worker takes
it when the lock has expired.

A sweep looks at every workflow that has not ended and at every workflow that ended inside the recovery
window with a stage still open. It pushes a message only when the queue holds none that does the same
work, and a message that a worker is handling counts as queued. These are the cases:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - What the store shows
     - What recovery pushes
   * - A workflow that has not started
     - ``StartWorkflow``
   * - A stage that can start, or whose start was cut off
     - ``StartStage``
   * - A task whose turn has come
     - ``StartTask``
   * - A task that is ``RUNNING``
     - ``RunTask``, or ``CompleteTask`` when its result is already stored
   * - A task that asked for a jump
     - ``JumpToStage`` with the stored target, context and outputs (stored from 0.42.0)
   * - A stage whose tasks and child stages have ended
     - ``CompleteStage``
   * - A stage that is ``PAUSED`` in a running workflow
     - ``ResumeStage``
   * - A ``SUSPENDED`` stage with a stored signal, or with a wake that is due
     - ``SignalStage``
   * - A stage whose parent has ended, that a region cancel names, or that lost a deferred choice
     - ``CancelStage`` or ``SkipStage``
   * - A canceled workflow that has not ended, also while it is ``PAUSED``
     - ``CancelWorkflow`` with the stored user and reason
   * - A workflow whose stages have ended, or in which a stage failed while others are still open
     - ``CompleteWorkflow``
   * - A workflow that has ended with a stage still open
     - ``CancelStage`` for that stage
   * - Workflows that wait for a free slot
     - ``StartWaitingWorkflows``

A workflow that is ``PAUSED`` and not canceled gets no message, because it waits for ``unpause``.

A sweep examines each workflow under a lock, so two sweeps that run at once push a message once. The
handler of a rebuilt message checks the stage or the task again. If the stage has changed since the
sweep read it, the handler drops a rebuilt cancel, skip, resume or jump.

Some requests exist only in the queue until a worker handles them. These are ``Orchestrator.cancel``,
``Orchestrator.restart``, a transient signal, a region cancel and an added instance. If someone deletes
such a message before a worker has handled it, the store has no trace of it, and you have to send the
request again.

A stage that asked for a jump under a release before 0.42.0 does not record the target. If its message
is gone, recovery logs the stage at ``ERROR`` and pushes nothing. Push ``JumpToStage`` with the target,
or cancel the workflow.

Recovery does not run the finalizers of a process that crashed. They live in the memory of that process.

.. note::

   ``max_recovery_age_hours`` is measured from the workflow's latest activity, with or
   without an ``application`` filter. The activity is the newest of the
   ``stabilize_updated_at`` stamps on the workflow, its stages and its tasks (set by a
   trigger when a state column changes), the start and end times, the stages'
   ``scheduled_time``, ``created_at_ms``, and the newest unconsumed signal. A workflow
   with no activity inside the window is reported ``stale`` and left as it is. Rows
   written before 0.34.0 carry no stamp. A workflow that was already old at the upgrade
   therefore stays unrecovered until something writes to it.

   The ``SignalStage`` of a stored signal names the signal's row. The handler drops the
   message if the row was consumed meanwhile. From 0.42.0 recovery also pushes it while
   only a timeout wake is queued for the stage.

Metrics
~~~~~~~

``stabilize.metrics.configure_metrics()`` picks the provider: OpenTelemetry when the
``opentelemetry`` package imports (a meter named ``stabilize`` on the application's
``MeterProvider``, so the values leave through the application's exporter), a logging provider
when ``STABILIZE_LOG_METRICS`` is set, and a no-op otherwise. The engine emits seven metrics.

=========================== ========= ======================================================
Name                        Kind      When, and tags
=========================== ========= ======================================================
workflow_count              counter   a workflow starts running (``application``)
workflow_duration_seconds   histogram a workflow completes (``application``, ``status``)
stage_duration_seconds      histogram a stage completes (``stage_type``, ``status``)
task_duration_seconds       histogram around each task execution (``task_type``, ``task_name``)
active_workflows            gauge     sampled: RUNNING workflows of the processor's tenant
queue_depth                 gauge     sampled: messages in the processor's queue table
queue_lag_seconds           gauge     sampled: age of the oldest message ready to be polled
=========================== ========= ======================================================

The processor's poll loop samples the three gauges every
``QueueProcessorConfig.metrics_sample_interval_seconds`` (30 by default, 0 turns the sampling
off). ``QueueProcessor.sample_metrics()`` samples them on demand. When a tenant is bound, every
metric carries it as the ``tenant`` tag. In single-tenant mode there is no tenant tag.

Automatic recovery (opt-in)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Rather than calling recovery yourself, you can have the :class:`QueueProcessor`
run it. Both options are **disabled by default**, so existing behavior is
unchanged:

.. code-block:: python

    from stabilize.queue.processor.config import QueueProcessorConfig

    config = QueueProcessorConfig(
        recover_on_start=True,            # one sweep, begun when start() is called
        recovery_interval_seconds=60.0,   # periodic sweeps (0 = disabled)
        recovery_application=None,        # optional filter
        recovery_max_age_hours=24.0,
    )
    processor = QueueProcessor(queue, config=config, store=store, task_registry=registry)
    processor.start()  # begins polling, and the first sweep runs beside it

From 0.38.0 ``start()`` returns once polling has begun, and the first sweep runs on the recovery
thread. Up to 0.37.0 ``start()`` ran the sweep first and polled only when it had ended. Call
``processor.run_recovery()`` before ``start()`` if you need the sweep to finish first.

A sweep reads the live workflows a page of 500 at a time, with a fixed number of statements for each
page. They read the workflows with their stages and tasks, their unconsumed signals and the region
cancels that name them, and they ask the queue which executions, stages and tasks have a queued message. A workflow that the page
shows to be idle beyond the window, or to need no message, is reported from the page. A workflow that
needs a message is then loaded on its own and examined under the recovery lock, as before.

``recover_on_start`` is enough for a script or a single process that is restarted. Processes that run
for weeks need ``recovery_interval_seconds`` too, because nothing else notices a message that was lost
while they run. You can also trigger a sweep yourself at any time:

.. code-block:: python

    results = processor.run_recovery()

A sweep that fails is logged, and the processor goes on handling messages.

Timeout Semantics by Isolation Mode
-----------------------------------

**Thread mode (the default) enforces soft timeouts only.** When a task exceeds
its timeout the engine raises ``TaskTimeoutError`` and the workflow proceeds
down the failure path — but the worker thread executing the task **cannot be
killed and keeps running** until the task function returns on its own. A hung
task therefore occupies one of the processor's ``max_workers`` slots
indefinitely, and the engine's duplicate-execution guard prevents the same task
from being retried for up to an hour. The engine logs a warning naming the
leaked thread whenever this happens.

For hard timeouts — the task is forcibly killed at the deadline — run with
``STABILIZE_ISOLATION_MODE=process``, which executes tasks in a subprocess. For
thread mode, prefer tasks that honor cooperative cancellation (below) so a
cancel or timeout can actually stop the work.

Cooperative Cancellation
------------------------

Python cannot forcibly kill a running thread, so a thread-mode timeout or stage
cancellation cannot interrupt a task that is already mid-execution. Long-running
tasks can opt into **cooperative** cancellation by checking a flag the engine
binds for the duration of execution:

.. code-block:: python

    from stabilize import Task, TaskResult, is_cancellation_requested

    class LongTask(Task):
        def execute(self, stage):
            for item in items:
                if is_cancellation_requested():
                    return TaskResult.terminal("Canceled")
                process(item)
            return TaskResult.success()

When a ``CancelStage`` is processed, the engine signals the cooperative token for
any running task in that stage. Tasks that never check the flag behave exactly as
before. ``raise_if_cancellation_requested()`` is also available and raises
``TaskCancelledError`` (treated as terminal).

For **hard** interruption of uncooperative/runaway tasks, run in process-isolation
mode, which can terminate the worker process:

.. code-block:: bash

    export STABILIZE_ISOLATION_MODE=process

The task runs on a copy of its stage. The copy has the context, which includes the outputs of earlier stages,
and no workflow behind it: ``stage.execution`` raises an error there, and ``stage.ancestors()`` is empty. A counter or a
cache that the task keeps in memory is not seen by the engine or by the next run.

The task, the stage's context and the result have to be picklable. An exception that cannot be sent
back is raised in the engine as a ``TransientError`` when it was transient and as a ``RuntimeError``
otherwise, with its type and text. A worker process that dies ends the task at once with its exit
code. The timeout covers the task and the transfer of its result. A worker process that is still there
5 seconds after SIGTERM is killed.

Pausing a Workflow
------------------

The store pauses a workflow, and the orchestrator resumes it:

.. code-block:: python

    store.pause(workflow.id, paused_by="ops")

    Orchestrator(queue, store=store).unpause(workflow)

A task that is running when you pause finishes this run. After that the workers start no further task and do
not poll a task again. They mark the waiting task and its stage as ``PAUSED``, and ``unpause`` continues there.

``unpause`` reads the workflow from the store, so give the orchestrator one. Without a store it raises
``RuntimeError`` when no stage of the workflow object that you pass is ``PAUSED``. ``store.resume`` changes
only the status of the workflow, and its stages stay paused.

Distributed Task Lease (opt-in)
-------------------------------

The in-process execution lock prevents one process from running the same task
twice concurrently. In a **multi-process / multi-node** deployment, an optional
DB-backed lease ensures that across processes only one worker executes a given
task at a time. It is **disabled by default**:

.. code-block:: bash

    export STABILIZE_TASK_LEASE=1
    export STABILIZE_TASK_LEASE_TTL_SECONDS=300   # how long a lease outlives a worker that stopped

When enabled, ``RunTaskHandler`` acquires a lease before executing a task and
releases it afterward. A worker that cannot acquire the lease returns the message to
the queue without spending one of its attempts, and logs it at INFO. The message comes
back after 0.25 s, then after twice as long each time up to the handler's retry delay,
and no later than the lease ends. Up to 0.41.0 the message was removed. When the holder
had been killed, the workflow then stayed ``RUNNING`` until a recovery sweep.

The worker that holds a lease extends it every third of the TTL while the task
runs, from 0.38.0. A lease lasts as long as its task while those extensions reach
the database. A worker that cannot extend a lease for two thirds of the TTL can
lose it to another worker. When another worker has taken the lease, the first one
logs an ERROR that names the task and counts ``stabilize.task_lease.lost``, and its
task keeps running. Set the TTL to several times the longest pause you expect
between a worker and its database.
From 0.43.0 the owner of a lease starts with ``PoolOptions.worker_id`` when the queue has one, so the leases
of a worker can be found by the name that its queue locks carry. A random part follows, because a
restarted worker must not take the leases of the process before it.
The TTL is how long a lease stays valid after a worker stops without releasing
it. The task runs again as soon as a worker finds that the lease has ended. No recovery
sweep is needed.
The default TTL is 300 seconds. It was 3600 up to 0.37.0, where a lease was not
extended and a task that ran longer than the TTL lost its lease while running.
From 0.38.0 the database's clock times a lease, and the TTL is counted from the
moment the lease is written. Up to 0.37.0 each worker used its own clock and read
it before the write, which shortened a lease by however long the write waited.
On PostgreSQL the ``task_leases`` table is created by ``stabilize mg-up`` (0.33.2 or
later); grant the runtime role ``SELECT, INSERT, UPDATE, DELETE`` on it. If the table
is missing, the handler refuses to start and names ``stabilize mg-up``. On SQLite the
table is created on demand.

.. note::

   The lease *narrows* the cross-process duplicate-execution window; it is not an
   exactly-once guarantee. A worker can crash after performing a side effect but
   before releasing the lease (another worker then runs the task again), so
   tasks with external side effects should still be **idempotent**.

DAG Readiness Evaluation
------------------------

Stabilize uses a pure function to evaluate stage readiness:

.. code-block:: python

    from stabilize.dag.readiness import (
        evaluate_readiness,
        PredicatePhase,
        ReadinessResult
    )

    result = evaluate_readiness(
        stage=stage,
        upstream_stages=upstream_stages,
        jump_bypass=False
    )

    if result.phase == PredicatePhase.READY:
        # All upstreams complete, proceed
        start_stage(stage)
    elif result.phase == PredicatePhase.NOT_READY:
        # Upstreams still running, re-queue
        requeue_message()
    elif result.phase == PredicatePhase.SKIP:
        # Conditions not met (upstream failed/canceled)
        skip_stage(stage, reason=result.reason)

The ``ReadinessResult`` includes:

*   ``phase``: READY, NOT_READY, SKIP, or UNDEFINED
*   ``reason``: Human-readable explanation
*   ``failed_upstream_ids``: List of upstream stages that failed

Key Files
---------

*   ``src/stabilize/handlers/start_stage/`` - ConcurrencyError handling
*   ``src/stabilize/persistence/store/`` - Optimistic locking implementation
*   ``src/stabilize/recovery.py`` - Crash recovery logic
*   ``src/stabilize/errors/`` - ConcurrencyError definition
*   ``src/stabilize/resilience/circuits.py`` - Circuit breaker factory
*   ``src/stabilize/resilience/bulkheads.py`` - Bulkhead manager
*   ``src/stabilize/resilience/config.py`` - Frozen configuration
*   ``src/stabilize/queue/dedup.py`` - Bloom filter deduplication
*   ``src/stabilize/dag/readiness.py`` - DAG readiness evaluation
*   ``src/stabilize/finalizers.py`` - Cleanup callback registry
