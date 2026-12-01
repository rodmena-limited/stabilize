Resilience
==========

Stabilize is designed to survive failures through optimistic locking, atomic deduplication, crash recovery, circuit breakers, bulkheads, and configuration versioning.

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

The ``StartStageHandler`` safely handles this by catching ``ConcurrencyError``:

.. code-block:: python

    try:
        with self.repository.transaction(self.queue) as txn:
            txn.store_stage(stage)
            txn.push_message(StartTask(...))
    except ConcurrencyError:
        # Another handler already started this stage - safe to ignore
        logger.debug("Stage already started by another handler")
        return

This is safe because the stage is already being processed by another handler, and message deduplication prevents duplicate task execution.

Atomic Deduplication
--------------------

Message processing is idempotent. The engine atomically checks if a message was processed *within the same transaction* as the state update. This guarantees "exactly-once" semantics for state transitions.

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

The bloom filter guarantees:

*   **No false negatives**: If it says "not seen", it's definitely new
*   **Low false positives**: ~0.1% chance of unnecessary DB lookups
*   **Thread-safe**: Safe for concurrent access

Monitor filter health:

.. code-block:: python

    dedup.fill_ratio        # 0.0 to 1.0 (reset when > 0.7)
    dedup.items_added       # Count of items marked
    dedup.size_bytes        # Memory usage
    dedup.should_reset()    # True if filter is getting full

Circuit Breakers
----------------

Circuit breakers prevent cascading failures when external services are down. After a threshold of failures, the circuit opens and subsequent calls fail fast without attempting the operation.

Stabilize provides per-workflow, per-task-type circuit breakers:

.. code-block:: python

    from stabilize.resilience.circuits import WorkflowCircuitFactory
    from stabilize.resilience.config import ResilienceConfig

    config = ResilienceConfig(
        circuit_failure_threshold=Fraction(5, 10),  # 50% failure rate
        circuit_cooldown_seconds=30.0,              # Wait 30s before retry
    )

    factory = WorkflowCircuitFactory(config)

    # Get circuit for a specific workflow and task type
    circuit = factory.get_circuit("workflow_123", "http")

Circuit breaker states:

*   **CLOSED**: Normal operation, requests pass through
*   **OPEN**: Failures exceeded threshold, requests fail immediately
*   **HALF-OPEN**: After cooldown, one request allowed to test recovery

When a circuit opens, a ``TransientError`` is raised:

.. code-block:: python

    from stabilize.errors import TransientError

    try:
        result = execute_with_resilience(...)
    except TransientError as e:
        if "Circuit breaker open" in str(e):
            # Back off and retry later
            pass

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

Customize via environment variables:

.. code-block:: bash

    export STABILIZE_BULKHEAD_HTTP_MAX_CONCURRENT=20
    export STABILIZE_BULKHEAD_SHELL_MAX_CONCURRENT=10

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

On startup, ``WorkflowRecovery`` scans for "stuck" workflows (e.g., process crash during execution) and re-queues them safely:

.. code-block:: python

    from stabilize.recovery import WorkflowRecovery, recover_on_startup

    # At application startup
    recovery = WorkflowRecovery(store, queue)
    results = recovery.recover_pending_workflows()

    # Or use the convenience function
    recover_on_startup(store, queue)

Recovery automatically:

*   Finds workflows in ``RUNNING`` or ``NOT_STARTED`` state
*   Re-queues their current stages for continuation
*   Uses idempotency to prevent duplicate work
*   Executes pending finalizers for crashed stages

.. note::

   ``max_recovery_age_hours`` is measured from the workflow's latest activity, with or
   without an ``application`` filter. The activity is the newest of the
   ``stabilize_updated_at`` stamps on the workflow, its stages and its tasks (set by a
   trigger when a state column changes), the start and end times, the stages'
   ``scheduled_time``, ``created_at_ms``, and the newest unconsumed signal. A workflow
   with no activity inside the window is reported ``stale`` and left as it is. Rows
   written before 0.34.0 carry no stamp. A workflow that was already old at the upgrade
   therefore stays unrecovered until something writes to it.

   A ``SUSPENDED`` stage that holds an unconsumed signal row and has no queued message
   gets a ``SignalStage`` naming that row. A signal buffered before a crash is therefore
   delivered after it. The handler drops the message if the row was consumed meanwhile.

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
page. They read the workflows with their stages and tasks, read their unconsumed signals, and ask the
queue which executions, stages and tasks have a queued message. A workflow that the page
shows to be idle beyond the window, or to need no message, is reported from the page. A workflow that
needs a message is then loaded on its own and examined under the recovery lock, as before.

``recover_on_start`` covers the single-process restart case. The periodic sweeper
is intended for long-running / distributed deployments where a *peer* worker may
have died — surviving workers re-queue the orphaned work. You can also trigger a
sweep manually at any time:

.. code-block:: python

    results = processor.run_recovery()

Recovery failures never disrupt message processing; they are caught and logged.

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
releases it afterward; a worker that cannot acquire the lease skips the duplicate
and logs it at INFO.

The worker that holds a lease extends it every third of the TTL while the task
runs, from 0.38.0. A lease lasts as long as its task while those extensions reach
the database. A worker that cannot extend a lease for two thirds of the TTL can
lose it to another worker. When another worker has taken the lease, the first one
logs an ERROR that names the task and counts ``stabilize.task_lease.lost``, and its
task keeps running. Set the TTL to several times the longest pause you expect
between a worker and its database.
The TTL is how long a lease stays valid after a worker stops without releasing
it. During that time a re-queued ``RunTask`` for the task is skipped. The task
runs again within the TTL plus one recovery interval after the worker stopped.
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
   before releasing the lease (the lease then expires and recovery re-queues), so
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

*   ``src/stabilize/handlers/start_stage.py`` - ConcurrencyError handling
*   ``src/stabilize/persistence/store.py`` - Optimistic locking implementation
*   ``src/stabilize/recovery.py`` - Crash recovery logic
*   ``src/stabilize/errors.py`` - ConcurrencyError definition
*   ``src/stabilize/resilience/circuits.py`` - Circuit breaker factory
*   ``src/stabilize/resilience/bulkheads.py`` - Bulkhead manager
*   ``src/stabilize/resilience/config.py`` - Frozen configuration
*   ``src/stabilize/queue/dedup.py`` - Bloom filter deduplication
*   ``src/stabilize/dag/readiness.py`` - DAG readiness evaluation
*   ``src/stabilize/finalizers.py`` - Cleanup callback registry
