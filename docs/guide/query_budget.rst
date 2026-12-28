Database round trips per stage
==============================

Running one no-op stage on PostgreSQL, from ``store()`` through
``process_all()``, issues **73** SQL statements. Each additional stage adds
**57**. ``tests/test_query_budget.py`` fails if either number rises, and
``audit/evaluations/measure_queries_per_stage.py`` prints the per-statement
breakdown.

A stage moves through seven queue messages: StartWorkflow, StartStage,
StartTask, RunTask, CompleteTask, CompleteStage and CompleteWorkflow. Each
message is polled and handled, and the handler's transaction marks it processed
and deletes its queue row in one statement.

0.35.0 reduced the one-stage count from 87 to 73 and each additional stage from
67 to 57:

- A message delivered for the first time is no longer looked up in
  ``processed_messages`` before it is handled. A row that was polled once cannot
  have been marked, and the mark inside the handler's transaction still refuses a
  duplicate. A redelivery is looked up as before.
- The acknowledgement was a ``DELETE`` in a transaction of its own after the
  handler returned. The transaction that marks the message now deletes the row,
  checked against the attempt the message was delivered at.

Both changes remove a transaction per message as well as a statement. A threaded
processor (``start()``) also polls once per chain of messages, not once per
message, which the synchronous count on this page does not show (see
:doc:`processor`).

From 0.41.0 a jump or a restart marks the messages that a worker holds for the stages
it resets. Each message for a stage that has been reset is therefore looked up once,
which adds one SELECT per message in the later passes of a loop. A stage that runs for
the first time is not affected.

Round trips (0.40.0)
--------------------

A statement count does not show how long a stage takes when PostgreSQL is on another
host. The engine waits for the server once per round trip, and a round trip costs the
network delay whatever it carries. Up to 0.39.0 a transaction of one statement was three
round trips: ``BEGIN``, the statement and ``COMMIT``. In tenancy mode the tenant arm was
a fourth.

From 0.40.0 the engine sends ``BEGIN``, the arm when one is due and the first statement
of a transaction in one round trip, through psycopg's pipeline mode. ``retrieve_stage``
and ``retrieve`` send their SELECTs in one round trip with no ``BEGIN`` and no
``COMMIT``, and PostgreSQL runs them as one implicit transaction. The reads of upstream,
downstream and synthetic stages and of ancestor outputs are also sent without a
``BEGIN`` and a ``COMMIT`` when the calling thread has no transaction open.

``tests/test_postgres_round_trips.py`` and
``audit/evaluations/probe_round_trips_per_stage.py`` count round trips from libpq's
protocol trace. In CI they measured:

==============================================  ==========  ==========
Round trips                                     0.39.0      0.40.0
==============================================  ==========  ==========
``retrieve_stage``, single and tenancy mode     6 and 7     1
``retrieve``, single and tenancy mode           5 and 6     1
claiming one message                            3           2
one-stage workflow in tenancy mode, 7 messages  155         62
one more stage in a chain, single mode          103 to 107  47 to 50
==============================================  ==========  ==========

The last row varies by two or three between runs, because the processor does some work
on a timer and that work falls into some runs. With PostgreSQL 95 ms away, 50 round
trips are about 4.8 s a stage and 107 are about 10 s.

Sending ``BEGIN`` together with the first statement costs CPU time in psycopg's pure-Python
implementation. Next to the database that is more than the saved round trip is worth: 0.40.0 and
0.41.0 used about 10 % more CPU time a workflow there than 0.38.0. From 0.42.0 the engine times
``SELECT 1`` on each new connection of that implementation. Where an answer arrives within 0.3 ms,
``BEGIN`` goes out on its own again, unless the transaction also has to set a tenant, which saves a
second round trip. Loading a stage or a workflow stays one round trip at any distance. The table
above holds for a server that is further away and for psycopg's C implementation.

``STABILIZE_PG_PIPELINE=1`` sends them together at any distance. ``STABILIZE_PG_PIPELINE=0``
(``false``, ``no`` and ``off`` work too) makes the engine
send each statement in a round trip of its own, as 0.39.0 does. The engine does the same
without being told where psycopg or libpq has no pipeline mode (psycopg before 3.1, libpq
before 14), and on a connection where your ``PoolOptions(configure=...)`` set
``isolation_level``, ``read_only`` or ``deferrable``. The statement budgets on this page
hold in 0.40.0 with the switch on and off.

One stage, by statement (0.31.0, before the two changes above)
--------------------------------------------------------------

.. code-block:: text

   9  SELECT * FROM pipeline_executions WHERE id = ...
   8  UPDATE queue_messages ... (poll; the last one finds the queue empty)
   7  INSERT INTO queue_messages ...
   7  SELECT 1 FROM processed_messages WHERE message_id = ...
   7  INSERT INTO processed_messages ...
   7  DELETE FROM queue_messages WHERE id = ...
   6  SELECT * FROM stage_executions WHERE id = ...
   6  SELECT * FROM stage_executions WHERE ... (ref_id = ANY(...) OR parent_stage_id = ...)
   6  SELECT * FROM task_executions WHERE stage_id = ...
   6  UPDATE stage_executions SET status = ...
   3  INSERT INTO task_executions ... (only tasks that changed)
  15  other statements, three or fewer each

0.31.0 reduced the one-stage count from 97 to 87 and each additional stage
from 87 to 67:

- ``store_stage`` ran ``SELECT id`` before every write to choose between UPDATE
  and INSERT. It now runs the optimistic-lock UPDATE first and looks for the
  row only when that UPDATE matched nothing, to tell a missing stage (INSERT)
  from a version or phase conflict (``ConcurrencyError``).
- ``store_stage`` rewrote every task row of the stage, bumping each task's
  version, on every write. It now writes only the tasks whose state differs
  from their row, the way an ORM flushes only dirty entities. Every task write
  goes through ``store_stage``, whose stage-version check runs first in the
  same transaction, so a conflicting writer is still rejected.
- ``retrieve_stage`` loaded synthetic children through ``get_synthetic_stages``,
  which borrowed a second pool connection while the first was held, and read
  the upstream stages in a separate statement. Both now come from one statement
  on the connection already held. On a pool of size one the old path could not
  complete (``PoolTimeout``); ``tests/test_retrieve_stage_single_connection.py``
  covers it.
- ``get_upstream_stages``, ``get_downstream_stages`` and
  ``get_synthetic_stages`` read the workflow row and every stage row of the
  workflow on each call, and attached the result through a weak reference only,
  so it was garbage-collected before the call returned. They no longer load it.
  The returned stages are detached, as they already were, and carry their tasks.

Each message now reads the workflow row once. RunTask reads the stage again
after the task has run, because a cancel or a signal can land while it runs.

0.30.0 reduced the one-stage count from 110 to 97:

- Each message was marked processed twice: inside the handler's transaction and
  again by the processor afterwards. The processor now skips its mark when the
  handler's committed transaction already recorded that message. A handler
  path that does not mark still gets the processor's mark.
- ``process_all`` counted the queue before every message. It now counts only
  when no message was ready, and still stops only when the queue is empty.

Tenancy mode (0.34.0)
---------------------

In tenancy mode the engine sets ``stabilize.tenant`` before the first statement of
every transaction it runs. The arm is one statement, and it also reads the mode record.
The budget test measured the same workflow in both modes.

=================  ===========  ============
Statements         single mode  tenancy mode
=================  ===========  ============
one stage          87           135
each extra stage   67           99
=================  ===========  ============

A one-stage workflow therefore runs 48 engine transactions. Single-tenant installs skip
the arm while the mode they last read is ``single`` and younger than 5 s. A
``PoolOptions(tenant_setting=...)`` brings the per-transaction statement back in
single-tenant mode, because the host's setting has to be set on each transaction.
