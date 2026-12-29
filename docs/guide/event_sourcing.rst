Event Sourcing
==============

Stabilize includes a built-in event sourcing system that records every state
transition as an immutable event. This enables full audit trails, time-travel
debugging, and analytics projections.

Overview
--------

When enabled, all handlers automatically record events as they process messages.
Events are appended to an event store and published to an in-process event bus
for real-time subscriptions.

Key capabilities:

*  **Audit trail**: Every workflow, stage, and task transition is recorded.
*  **Event replay**: Reconstruct workflow state at any point in time.
*  **Projections**: Build metrics, timelines, and custom views from events.
*  **Subscriptions**: React to events in real-time (logging, webhooks, etc.).
*  **Snapshots**: Speed up replay for long-running workflows.

Quick Setup
-----------

Enable event sourcing with a single call:

.. code-block:: python

   from stabilize.events import configure_event_sourcing, SqliteEventStore

   event_store = SqliteEventStore("sqlite:///events.db", create_tables=True)
   configure_event_sourcing(event_store)

   # That's it — all handlers now record events automatically.

The ``configure_event_sourcing`` function sets up an event recorder and an event bus
for the process. Handlers find the recorder by themselves, so no changes
to existing workflow code are needed.

A process that serves several tenants calls it once for each, with the event store of that tenant and before
it builds the tenant's processor:

.. code-block:: python

   for tenant in ("acme", "globex"):
       configure_event_sourcing(PostgresEventStore(dsn, tenant=tenant))

The handlers, ``emit_progress`` and a pause through the store write to the recorder of the workflow's tenant.
The event bus is shared, and the subscriptions made before a further call stay. When a process has recorders
and none for a tenant that it serves, ``QueueProcessor`` refuses to start for this tenant, and elsewhere the engine logs
one warning that the tenant's events are not stored. Up to 0.42.0 a process had one recorder. A second
call replaced it together with the bus, and the events of the first tenant were lost without a message.

Event Types
-----------

Events are organized by entity lifecycle:

**Workflow events:**

=========================  ==========================
Event Type                 Description
=========================  ==========================
``workflow.created``       Workflow was created
``workflow.started``       Workflow execution started
``workflow.completed``     Workflow finished successfully
``workflow.failed``        Workflow failed
``workflow.canceled``      Workflow was canceled
``workflow.paused``        Workflow was paused through the store
``workflow.resumed``       A paused workflow was resumed
=========================  ==========================

``workflow.paused`` carries ``paused_by`` and ``pause_time``. ``workflow.resumed``
carries ``resume_time`` and ``paused_ms``. Both are recorded in the transaction
that writes the status, whether the pause came from ``WorkflowStore.pause``, the
monitor, ``Orchestrator.unpause`` or a ``ResumeStage`` message.

**Stage events:**

=========================  ==========================
Event Type                 Description
=========================  ==========================
``stage.started``          Stage execution started
``stage.completed``        Stage finished successfully
``stage.failed``           Stage failed
``stage.skipped``          Stage was skipped
``stage.canceled``         Stage was canceled
``stage.suspended``        Stage is waiting for a signal (WCP-23/24)
``stage.resumed``          A signal released a suspended stage
=========================  ==========================

A ``stage.suspended`` event is what makes a human-approval wait legible: without
it a multi-day wait is an unexplained silence between ``task.started`` and
``task.completed``, and a replay shows the stage RUNNING. The matching
``stage.resumed`` carries the signal name, and its ``metadata.actor`` is whoever
sent the signal — see :doc:`agentic`.

**Task events:**

=========================  ==========================
Event Type                 Description
=========================  ==========================
``task.started``           Task execution started
``task.completed``         Task finished successfully
``task.failed``            Task failed
``task.retried``           Task is being retried
=========================  ==========================

**Routing events:**

=========================  ==========================
Event Type                 Description
=========================  ==========================
``jump.executed``          A jump moved control to another stage
=========================  ==========================

``jump.executed`` carries ``from_stage_id``, ``to_stage_id`` and a ``jump_type``
of ``self_loop``, ``backward``, ``forward`` or ``restart``. It is what makes a
loop or a retry visible: without it a workflow that looped forty times replays
as though it ran once. A jump forward to a stage that has already started moves no
control, and it is not recorded.

**State events:**

=========================  ==========================
Event Type                 Description
=========================  ==========================
``status.changed``         A handler moved a stage or a workflow to a new status
``context.updated``        A task result changed keys of its stage's context
``outputs.updated``        A task result changed keys of its stage's outputs
=========================  ==========================

``task.failed`` and ``stage.failed`` carry the text of the failure under ``error``, and
``task.retried`` carries the text of the last run under ``last_error``. The same text is stored on
the task row under ``task_exception_details``, where the monitor reads it. Up to 0.40.0 these fields
held a fixed text or nothing.

``status.changed`` carries ``old_status`` and ``new_status`` and is recorded in
the store transaction that writes the new status. A transaction that rolls back
takes its ``status.changed`` with it. Task transitions are carried by the
``task.*`` events and are not repeated here. A jump, a restart and the next
firing of a multi-merge return stages to NOT_STARTED, and each of these stages has
its own ``status.changed``. Up to 0.40.0 they had none.

A stage that ends has one ``stage.completed``, ``stage.failed``, ``stage.skipped``
or ``stage.canceled`` event for that end. This includes a stage that never ran,
such as a join that no upstream can meet. ``stage.failed`` carries the reason.

``metadata.correlation_id`` is the id of the event's workflow. ``metadata.actor`` is
the user that the handled message names, else ``system``.

``context.updated`` and ``outputs.updated`` carry ``changed_keys`` and never the
values. With an audit key (``PoolOptions.audit_key`` on the event store, else
``STABILIZE_AUDIT_KEY`` as UTF-8 bytes) they also carry ``digest_alg``
(``hmac-sha256/stabilize-canonical-json/1``) and ``digests``, the HMAC of each
value's canonical JSON. A reader holding the key can check a value it was given
against the log without the log storing it. A value that cannot be encoded has
``None`` for its digest. ``stage.completed`` carries the stage's outputs as it
did before.

Events written by 0.34.0 and later carry ``schema_version`` 2. The engine's
migrator upcasts version-1 events on read and adds ``changed_keys`` to any
version-1 ``context.updated`` or ``outputs.updated`` event that carried values.
A build older than 0.34.0 skips version-2 events during replay.

Subscribing to Events
---------------------

Use the event bus to receive events in real-time:

.. code-block:: python

   from stabilize.events import get_event_bus, EventType

   bus = get_event_bus()

   # Subscribe to all events
   bus.subscribe("logger", lambda e: print(f"{e.event_type.value}: {e.entity_id}"))

   # Subscribe to specific event types
   bus.subscribe(
       "failure-alert",
       lambda e: send_alert(e),
       event_types={EventType.WORKFLOW_FAILED, EventType.TASK_FAILED},
   )

   # Filter by workflow
   bus.subscribe(
       "workflow-monitor",
       lambda e: track(e),
       workflow_filter="my-workflow-id",
   )

A subscription receives the events of one tenant. ``subscribe(..., tenant="acme")`` names it. Without the
argument it is the tenant of the calling thread, for example inside a task, and otherwise the tenant that
``configure_event_sourcing`` was called for last. A subscription made before the first call is for the tenant of
that call. In a process with several tenants, name the tenant. ``tenant="*"`` receives the events of all tenants. When a
subscription that named no tenant would have received another tenant's event, the bus logs one warning. Up to
0.41.0 such a subscription received the events of all tenants in the process. In a schema without tenants
nothing changes.

Projections
-----------

Projections build read-only views from events. Stabilize includes two built-in
projections:

**WorkflowTimelineProjection** — builds a human-readable execution timeline:

.. code-block:: python

   from stabilize.events import WorkflowTimelineProjection

   timeline_proj = WorkflowTimelineProjection(workflow.id)

   # Apply events (from store or via bus subscription)
   for event in event_store.get_events_for_workflow(workflow.id):
       timeline_proj.apply(event)

   timeline = timeline_proj.get_state()
   print(f"Duration: {timeline.total_duration_ms}ms")
   print(f"Status: {timeline.status}")

   for entry in timeline_proj.get_stages():
       print(f"  {entry.event_type}: {entry.entity_name} ({entry.duration_ms}ms)")

**StageMetricsProjection** — aggregates execution metrics:

.. code-block:: python

   from stabilize.events import StageMetricsProjection

   metrics = StageMetricsProjection()

   # Subscribe to the bus for real-time metrics
   bus.subscribe("metrics", metrics.apply)

   # After workflows run, query metrics
   for stage_type, m in metrics.get_state().items():
       print(f"{stage_type}: {m.execution_count} runs, {m.success_rate:.0f}% success")

Event Replay
------------

The ``EventReplayer`` reconstructs workflow state from events:

.. code-block:: python

   from stabilize.events import EventReplayer

   replayer = EventReplayer(event_store)

   # Rebuild current state
   state = replayer.rebuild_workflow_state(workflow.id)
   print(state["status"])
   print(state["stages"])

   # Time-travel: state at a specific sequence number
   partial = replayer.rebuild_workflow_state(workflow.id, as_of_sequence=50)

   # Time-travel: state at a specific point in time
   from datetime import datetime, UTC
   historical = replayer.time_travel_query(workflow.id, as_of_time=some_datetime)

A stage in the rebuilt state has the last status the log names, NOT_STARTED
included. A stage that returned to NOT_STARTED has no start time, end time, outputs
or error until it runs again. A stage without an event is not in ``stages``.

Schema Evolution (Upcasting)
----------------------------

As your application evolves, the shape of event payloads may change. Stabilize
can **upcast** historical events to the current schema version during replay, so
old events are interpreted correctly by current code.

Register migrations on the global event migrator. They are applied automatically
(and leniently) on the replay path:

.. code-block:: python

   from stabilize.events import get_event_migrator, Event

   migrator = get_event_migrator()

   @migrator.register(from_version=1, to_version=2)
   def _v1_to_v2(event: Event) -> Event:
       data = dict(event.data)
       data["status"] = data.pop("legacy_status", None)  # rename a field
       return Event(
           event_id=event.event_id,
           event_type=event.event_type,
           timestamp=event.timestamp,
           sequence=event.sequence,
           entity_type=event.entity_type,
           entity_id=event.entity_id,
           workflow_id=event.workflow_id,
           version=event.version,
           data=data,
           metadata=event.metadata,
           schema_version=2,
       )

Behavior:

*  **No migrations registered → no-op.** Replay is byte-for-byte unchanged (this
   is the default).
*  **Lenient on read.** If a step in the migration chain is missing, replay does
   not raise — the event is applied as-is. (The explicit ``migrator.migrate(...)``
   API is strict by default for tooling that wants to fail loudly.)
*  Upcasting targets ``CURRENT_SCHEMA_VERSION``; bump it when you introduce a new
   event shape and register the matching migration.

Event Stores
------------

Three event store backends are available:

**SQLite** (development, testing, and single-node production):

.. code-block:: python

   from stabilize.events import SqliteEventStore
   store = SqliteEventStore("sqlite:///events.db", create_tables=True)

**PostgreSQL** (production, requires ``stabilize[postgres]``):

.. code-block:: python

   from stabilize.events import PostgresEventStore
   store = PostgresEventStore("postgresql://user:pass@host/db")

The store creates no tables. ``stabilize mg-up`` (0.33.2 or later) creates ``events``,
``snapshots`` and ``event_subscriptions`` in the target schema, and the store refuses
to construct, naming ``stabilize mg-up``, until they exist.

Snapshots
---------

For long-running workflows with many events, snapshots speed up replay by
providing periodic checkpoints:

.. code-block:: python

   from stabilize.events import EventReplayer, SnapshotPolicy, SnapshotStore

   # Snapshot every 100 events
   policy = SnapshotPolicy(event_interval=100)
   snapshot_store = SnapshotStore(event_store, policy)

   # The replayer uses snapshots automatically when available
   replayer = EventReplayer(event_store, snapshot_store=snapshot_store)
   state = replayer.rebuild_workflow_state(workflow.id)  # Starts from latest snapshot

.. note::

   The engine does not create snapshots for you. The replayer will use a
   snapshot if one exists, but nothing currently writes them, so replay reads
   the full event stream unless your application calls
   ``SnapshotStore.create_workflow_snapshot`` itself.


Guarantees
----------

**Reading an event a newer build wrote.** An ``event_type`` this build does not
recognise resolves to ``EventType.UNKNOWN`` with the original string preserved in
``event.data["_raw_event_type"]``, and replay ignores it. An event whose
``schema_version`` is newer than this build's is refused under strict migration
and skipped during replay, rather than being applied with the wrong field
layout.

This matters for rolling deploys: before this, a single unrecognised row raised
inside row-to-event conversion and failed the **entire** query — replay,
``WorkflowStream`` and every durable subscription over that store, not just that
one event.

**Delivery order on PostgreSQL.** ``events.sequence`` is a ``BIGSERIAL``,
assigned at INSERT and not at COMMIT, so a transaction that inserted an earlier
sequence can commit after a later one. A cursor that advanced by sequence would
step over it permanently. Durable subscriptions therefore track a commit
watermark rather than a sequence, and deliver in commit order.

Delivery is therefore held behind the oldest write transaction that is open on the
database server, in any database and for any tenant. One long transaction delays all
subscriptions, and they catch up at the first poll after it has ended. This requires PostgreSQL 13 or newer; below that the engine keeps the
sequence cursor and logs a warning naming the loss mode. SQLite is unaffected —
its write lock has always made commit order equal sequence order.

The position is the pair ``(commit id, sequence)`` of the last event delivered,
stored in ``event_subscriptions.last_commit_cursor`` and ``last_commit_sequence``.
A poll that fills its batch leaves the position on the batch's last event, and
the next poll carries on from there. Releases before 0.34.0 moved the position to
the watermark after each poll. A full batch therefore lost the events that had
not fitted in it.

Durable subscriptions
---------------------

``SubscriptionManager`` polls the store and calls a handler per event. A
subscription's position survives restarts. Load it by id to carry on.

.. code-block:: python

   from stabilize.events import SubscriptionManager

   manager = SubscriptionManager(event_store, poll_interval=1.0, batch_size=100)
   manager.create_subscription("billing", handler, start_from="latest")
   manager.start()

   # after a restart
   manager = SubscriptionManager(event_store)
   manager.load_subscription("billing", handler)
   manager.start()

``start_from`` is ``"latest"`` (events committed after the subscription was
created), ``"beginning"``, or a sequence number as a string, which delivers the
events after that sequence. Under commit order a sequence start can deliver an
event at or before that sequence a second time when its transaction committed
late. No event after the sequence is missed. A subscription saved by an earlier
release with only a sequence position is given a commit position from that
sequence the first time it is loaded.

When a handler raises, the subscription stops at that event and tries it again. The events before
it in the batch are not delivered a second time while the process runs. The wait between two tries
starts at ``poll_interval`` and doubles up to 60 seconds, and it returns to ``poll_interval`` after
the handler has accepted the event. A process that stops in between delivers the batch again from the
stored position, and a handler therefore has to accept an event it has already seen.

By default there is no limit on the number of tries. ``create_subscription(..., max_errors=10)``
disables the subscription after that many consecutive failures. The flag is stored with the
subscription, which stops a restart from resuming a handler that was failing.
``enable_subscription(id)`` turns it back on and clears the error count. Up to 0.40.0 every
subscription was disabled after 10 failures, which took about 10 seconds. One that was disabled this
way stays disabled after the upgrade until you enable it. ``get_subscription_status(id)`` reports ``enabled``,
``error_count``, the position and the lag.

Purging events
--------------

``EventStore.purge_events`` deletes a tenant's events below a sequence or before
a time, in batches of 10,000 rows:

.. code-block:: python

   from stabilize.events import SubscriptionBehindError

   try:
       deleted = event_store.purge_events(before=datetime.now(UTC) - timedelta(days=90))
   except SubscriptionBehindError as exc:
       print(exc.subscriptions)

It refuses while an enabled durable subscription still has undelivered events
inside the bound, naming the subscriptions, because the purge would make them
skip those events. Let the subscription catch up, disable or delete it, or
pass ``ignore_subscriptions=True``. ``dry_run=True`` returns the count without
deleting. A workflow whose events are purged replays from its snapshot if one
exists and from the remaining events otherwise.

The same operation is ``stabilize purge-events``::

    stabilize purge-events --db-url postgres://... --older-than-days 90 --dry-run
    stabilize purge-events --db-url postgres://... --older-than-days 90
    stabilize purge-events --db-url postgres://... --before-sequence 500000 --ignore-subscriptions

It takes ``--tenant`` or ``--all-tenants`` in tenancy mode and exits non-zero
when a subscription is behind.

**Transactionality.** Events are appended inside the same transaction that
commits the state they describe, and a rollback removes them with it. A handler
appends its lifecycle event inside the transaction that queues
the next message. Another worker therefore cannot handle that message before the
event is in the log. This holds for ``workflow.created``, ``workflow.started``,
``workflow.completed``, ``workflow.failed``, ``workflow.canceled``,
``stage.started``, ``stage.completed``, ``stage.failed``, ``stage.skipped``,
``stage.canceled``, ``task.started``, ``task.completed`` and ``task.failed``.

An event store on a *different* database from the workflow store shares no
transaction with it. The append still comes before the commit. A failed append
fails the transaction, and the message is retried. A transaction that rolls back
after the append leaves that event in the log.

While a message is handled, an engine event appended with no store transaction
open on the thread is a delivery defect. :doc:`error_handling` describes how the
processor reports one.

Logs written by 0.34.5 and earlier are not rewritten. They can hold more than one
completion event for a workflow, and no ending event for a workflow that was
canceled before it started or while it waited for a concurrency slot. Replay
applies events in sequence order, and the workflow store remains the authority on
current state.
