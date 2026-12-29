Persistence
===========

Stabilize supports two backends. Both support full ACID transactions and optimistic locking.

SQLite
------

Best for development, testing, and single-node workloads.

*   Zero configuration required — the schema is created automatically.
*   Uses the ``DELETE`` journal by default for simple, predictable locking.

.. code-block:: python

    store = SqliteWorkflowStore("sqlite:///:memory:")
    # or
    store = SqliteWorkflowStore("sqlite:///./workflows.db")

Journal mode (WAL, opt-in)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The default journal mode is ``DELETE``. For higher read/write concurrency on a
single node you can opt into **WAL** (Write-Ahead Logging) without any code
change:

.. code-block:: bash

    export STABILIZE_SQLITE_JOURNAL_MODE=WAL

Or programmatically:

.. code-block:: python

    from stabilize.persistence.sqlite_config import SqliteConfig

    config = SqliteConfig(journal_mode="WAL")  # default is "DELETE"

The value is validated against an allow-list (``DELETE``, ``TRUNCATE``,
``PERSIST``, ``MEMORY``, ``WAL``, ``OFF``); an unknown value safely falls back
to ``DELETE``. When WAL is active, ``wal_autocheckpoint`` is applied per the
optimization tier.

Schema migrations
~~~~~~~~~~~~~~~~~~

The SQLite schema is versioned. ``create_tables()`` installs the baseline schema
(version 1) and then runs a small forward-only migration runner that records
applied versions in a ``schema_migrations`` table. This means:

*   New databases are stamped at the baseline version automatically.
*   **Existing, pre-versioning databases upgrade in place** — they are stamped at
    the baseline without re-running the baseline DDL, then any newer migrations
    are applied in order.
*   Re-running the migrator is idempotent.

Future schema changes are added as ordered, additive entries to
``stabilize.persistence.sqlite.migrations.MIGRATIONS``.

PostgreSQL
----------

Required for "Airport Grade" production deployments.

*   Uses ``psycopg`` (v3) connection pooling.
*   Supports massive concurrency via ``SKIP LOCKED`` (in queue implementation) and efficient indexing.

.. code-block:: bash

    # Migrations
    export MG_DATABASE_URL="postgres://user:pass@localhost:5432/stabilize"
    stabilize mg-up

``mg-up`` runs migretti (``mg verify``, then ``mg apply``) on the migration files
shipped in the package. migretti records them in ``_migrations`` in the target
schema, or in a history schema of their own (below). On a database set up by
stabilize 0.33.1 or earlier, the first ``mg-up`` records the existing history in
migretti without running the SQL again and leaves the old ``stabilize_migrations``
table in place.

A schema that has stabilize's tables and no migration history at all is adopted.
``mg-up`` compares the catalog (tables, column types, indexes, sequence types) with
what each migration's SQL creates, records the migrations up to the level the
schema matches without running them, and applies the rest. ``mg-status`` marks
those migrations ``untracked`` until then.

``mg-up`` stops with exit 1 before changing anything when an applied migration's
file has changed, when a history row matches no shipped version of its file, or
when an untracked schema matches no migration level. The refusal names the
mismatching tables and columns. Concurrent runs against one database wait for each
other, up to ``--lock-timeout`` seconds (default 900).

By default tables are created in the connection's default schema (usually
``public``). To keep them in a dedicated schema, add ``?schema=`` to the URL
(or set ``MG_SCHEMA``, or a ``schema:`` key under ``database:`` in the file
named by ``--config``); ``mg-up`` creates the schema if missing and applies all
migrations into it. Point the runtime store at the same schema with a
``search_path`` option in the DSN:

.. code-block:: bash

    export MG_DATABASE_URL="postgres://user:pass@localhost:5432/stabilize?schema=stabilize"
    stabilize mg-up

.. code-block:: python

    store = PostgresWorkflowStore(
        "postgres://user:pass@localhost:5432/stabilize?options=-csearch_path%3Dstabilize"
    )

Do not name the schema after the connecting role. PostgreSQL's default
``search_path`` is ``"$user", public``, so with a role called ``stabilize`` a
schema called ``stabilize`` is searched before ``public`` for every unqualified
name, and another project's migretti then reads stabilize's ``_migrations`` as
its own. ``mg-up`` refuses that combination (0.34.0). The examples above assume
the role is not called ``stabilize``.

Without ``?schema=``, both the migrator and the runtime store use the
connection's default schema and the DSN needs no options:

.. code-block:: python

    store = PostgresWorkflowStore("postgres://user:pass@localhost:5432/stabilize")

The CLI reads a URL as libpq does. When a URL names the host, port, user or
database both in the URL and as a query parameter (``?host=``, ``?dbname=``), the
query parameter wins, so ``mg-up`` migrates the database the engine connects to.
A URL without a user or port leaves them to libpq's defaults (``PGUSER``,
``PGPORT``, the operating system user), as the engine does.
``schema`` and ``history_schema`` are stabilize's own parameters and are not passed
to libpq. ``MG_SCHEMA`` and ``MG_HISTORY_SCHEMA`` apply only when the URL names
neither.

``monitor``, ``prune-signals``, ``prune-processed``, ``purge-workflows`` and ``purge-events`` read
``?schema=`` and ``MG_SCHEMA`` in the same way and work on the tables of that schema.

Sharing a schema with your own migretti history
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

migretti keeps one ``_migrations`` table per schema. If stabilize's tables live in
a schema whose ``_migrations`` belongs to your project (usually ``public``), keep
stabilize's history in a schema of its own:

.. code-block:: bash

    stabilize mg-up --db-url "$DATABASE_URL" --history-schema stabilize_history

The tables stay in ``public``. Only ``_migrations`` and ``_migrations_log`` go to
``stabilize_history``. The URL parameter ``history_schema=`` and the environment
variable ``MG_HISTORY_SCHEMA`` do the same, and ``mg-status`` takes the same flag.
Later runs find the history schema without the flag, whatever its name.

If your own migrations alter stabilize's tables, run ``mg-up`` before them on a
fresh database. An install that predates 0.33.3, with ``stabilize_migrations``
beside your project's history, is taken over into ``stabilize_history`` on the first
``mg-up`` without moving any table or running any migration SQL again.

``mg-up`` refuses, before creating anything, when the history schema is the target
schema, when stabilize's history is already in the target schema, and when the
history schema holds your project's history or the history of stabilize's tables
in a different schema. Two stabilize schemas in one database each keep their own
history.

.. warning::

   Scope ``search_path`` to the connections Stabilize owns — the workflow
   store, the queue, and the event store. Do **not** apply it to a database URL
   that non-Stabilize application code also uses.

   In a hybrid deployment (application tables in ``public``, Stabilize tables in
   ``stabilize``) a globally applied ``search_path`` silently re-resolves every
   unqualified application query whose table name Stabilize also uses. The
   reported case is ``snapshots``: an application register table of that name
   and the event store's own ``snapshots`` table both exist, so a bare
   ``SELECT ... FROM snapshots`` in the application starts reading the event
   store instead. Nothing errors — the query simply returns the wrong rows.

   For the same reason, administrative or housekeeping queries that read
   Stabilize tables over an unscoped pool must schema-qualify their table names
   (``stabilize.pipeline_executions``, not ``pipeline_executions``).

   A Stabilize-only database has no such collision, and can set the option on
   the single shared DSN.

Pool options and idle cost
~~~~~~~~~~~~~~~~~~~~~~~~~~

``PostgresWorkflowStore`` and ``PostgresQueue`` both accept ``options=PoolOptions(...)``.
Pools are keyed by connection string and options, so pass the **same** ``PoolOptions``
instance to both to share one pool:

.. code-block:: python

    from stabilize.persistence.pool_options import PoolOptions

    options = PoolOptions(min_size=1, max_size=4)
    store = PostgresWorkflowStore(dsn, options=options)
    queue = PostgresQueue(dsn, options=options)

Without options each gets the default pool (``min_size=5``, ``max_size=15``).

``check``, ``reset`` and ``max_idle`` are passed to psycopg_pool's
``ConnectionPool``. ``check`` runs when a connection is handed out and ``reset``
when it is returned. ``max_idle`` is how many seconds an idle connection above
``min_size`` is kept (psycopg_pool's default is 600). They need psycopg-pool 3.2.0
or later.

``on_borrow`` runs each time the engine borrows a connection, before any engine
statement, for reads and transactions alike. It must leave the connection outside
a transaction, by committing or by using autocommit. A borrow it leaves inside a
transaction fails with ``stabilize.persistence.borrow_hook.BorrowHookError``, and
the connection goes back to the pool. An exception raised in ``on_borrow`` reaches
the caller.

One connection per thread
~~~~~~~~~~~~~~~~~~~~~~~~~

From 0.40.0 a thread that holds a connection from a pool takes no second connection from
that pool. A read made through the store or the queue while the thread is inside
``store.transaction()`` runs on the transaction's connection when it is for the same
tenant. In 0.39.0 such a read took a second connection, and a pool whose connections
were all held by threads waiting for a second one stood still until ``acquire_timeout``
ran out.

Code of your own that reads inside ``store.transaction()`` sees three differences on
PostgreSQL. The read returns what the transaction has written and not yet committed, as
it always has on SQLite, where 0.39.0 returned committed rows only. A read whose statement
fails with a database error fails the transaction it runs in. After a statement of the
transaction has failed, a read raises psycopg's ``InFailedSqlTransaction`` until the
transaction is rolled back.

In CI a chain, a join, a failing task, a stage resumed by a signal and a cancelled
workflow each ran to the end on a pool of one connection, driven from one thread. From
0.40.0 the test suite fails a test in which a thread borrows from a pool it already
holds, and that covers the threaded processor too.

0.40.0 also sends fewer round trips to PostgreSQL. From 0.42.0 the engine measures how far away
the server is and leaves out the part that costs more than it saves on the same machine. The
``STABILIZE_PG_PIPELINE`` variable overrides that choice, and :doc:`query_budget` describes both.

Behind PgBouncer
~~~~~~~~~~~~~~~~

In session mode PgBouncer needs no settings for the engine. In transaction mode it needs:

.. code-block:: ini

    pool_mode = transaction
    ignore_startup_parameters = options
    max_prepared_statements = 200
    server_reset_query_always = 1

The engine sends its session timeouts, and the ``search_path`` of ``schema=``, as the startup parameter
``options``. A PgBouncer that does not have ``options`` in ``ignore_startup_parameters`` refuses the
connection. From 0.42.0 the error that ends the wait for a connection says so.

A PgBouncer that ignores ``options`` drops the timeouts, and the first borrow logs a warning for each
one that is not in force. Versions before 1.26 also drop the ``search_path``. Set both for the role that
the engine connects as:

.. code-block:: sql

    ALTER ROLE app_b_engine SET search_path = app_b;
    ALTER ROLE app_b_engine SET lock_timeout = '30s';

From 0.42.0 the store and the queue check at their first use that the table names lead to the schema you
gave. If they do not, that use raises ``EngineSchemaError`` before anything is written, and the error
names the schema found and the one expected. Up to 0.41.0 the engine wrote to the tables of the same
names in ``public`` when that schema had them. The check also covers a ``connect_kwargs["options"]`` of
your own that has no ``search_path``.

The wake channel (``idle_poll_ms``) does not work through a pooler in transaction mode, see
:doc:`processor`.

Is the database healthy
~~~~~~~~~~~~~~~~~~~~~~~

``store.is_healthy(timeout=5.0)`` returns False unless the store can do its work. On PostgreSQL it
checks that

* a connection is free and the server answers, both within ``timeout`` seconds;
* the server is not a standby and accepts writes;
* the server has room. The check writes a temporary file of about 300 kB in the default tablespace of
  the database, and a server without room refuses it. It skips this when the role's ``temp_file_limit``
  is 1 MB or less.

On SQLite it reads the file, and checks that the file and its folder can be written and that the disk
has 1 MB free. A file that another connection has locked for longer than ``timeout`` counts as unhealthy.

Up to 0.41.0 the check was ``SELECT 1``. It returned True on a read-only standby and on a full disk, and
it did not return at all when the server had stopped answering on an open connection.

When the network goes silent
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

From 0.42.0 the engine's connections carry these libpq settings:

========================  ==========  ==================================================================
Setting                   Value       What it bounds
========================  ==========  ==================================================================
``connect_timeout``       10 s        one attempt to connect
``tcp_user_timeout``      60 s        how long sent data may stay unacknowledged
``keepalives_idle``       30 s        silence before the first keepalive probe
``keepalives_interval``   10 s        time between probes
``keepalives_count``      3           probes without an answer before the connection ends
========================  ==========  ==================================================================

A statement whose server or network path has gone fails after about a minute, and the message is
delivered again. Without these settings Linux waits about fifteen minutes when data is on its way, and
without a limit when the client only waits for an answer. A value in ``connect_kwargs``, in the
connection string or in ``PGCONNECT_TIMEOUT`` is kept.

They do not help when the server's machine still answers at the TCP level and PostgreSQL does not. Set
``PoolOptions(statement_timeout=...)`` for that, or restart the process when ``is_healthy`` stays False.

When PostgreSQL comes back
~~~~~~~~~~~~~~~~~~~~~~~~~~

While PostgreSQL refuses connections, the pool tries again in series of 10 s. The attempts of a series
follow each other after 1, 2 and 4 s, and the next series begins when one ends. The pool finds a server
that is back within about 5 s, however long it was away. ``PoolOptions(reconnect_timeout=...)`` sets the
length of a series in seconds. A longer series makes fewer attempts and has longer pauses.

A pool that has its ``min_size`` connections, or whose ``min_size`` is 0, begins another series only while a caller
waits for a connection. The next caller starts one at once.

Up to 0.41.0 a series lasted 300 s and its pauses doubled up to 128 s, so a worker could stay without a
connection for that long after the server had come back.

Several tenants on one database
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

From 0.34.0 the engine keeps tenants apart itself. Put the schema in tenancy mode (see
`Tenancy mode`_ below), then build one set of parts and one processor per tenant:

.. code-block:: python

    options = PoolOptions(tenant_setting="app.current_tenant")
    store = PostgresWorkflowStore(dsn, tenant="acme", options=options)
    queue = PostgresQueue(dsn, tenant="acme", options=options)
    events = PostgresEventStore(dsn, tenant="acme", options=options)
    configure_event_sourcing(events)
    processor = QueueProcessor(queue, store=store, ...)
    processor.start()

One process can do this for several tenants. Each call of ``configure_event_sourcing`` adds the recorder of one
tenant, and a processor finds the recorder of its own (see :doc:`event_sourcing`). Up to 0.42.0 a second call
replaced the first, and the events of the first tenant were lost. "What tenants share" below says
what a common process or pool means for the speed of each tenant.

Every row the engine writes carries ``stabilize_tenant = 'acme'``, every statement it
runs filters on that value, and the fence refuses a write from any connection that does
not carry the tenant. The parts for different tenants may share one pool. On each
transaction the engine sets ``stabilize.tenant``. With ``tenant_setting`` it sets your own
setting too, and a policy of yours written against ``current_setting('app.current_tenant',
true)`` keeps working. ``tests/test_tenant_isolation.py`` runs two tenants through every
public operation of the store, queue and event store on both backends and checks that
neither sees the other's rows.

The 0.33 recipe, a session-level ``on_borrow`` hook that sets a host setting from a
``ContextVar`` before ``QueueProcessor.start()``, still works for a single-tenant install
that keeps its own ``tenant_id`` column and policies. It no longer isolates tenants on
its own in 0.34: use tenancy mode for that.

An idle ``QueueProcessor`` polls once per ``poll_frequency_ms`` and every poll is one
transaction. Measured on PostgreSQL 16 for one idle processor:

=====================  ===================  ==================
``poll_frequency_ms``  transactions/second  transactions/day
=====================  ===================  ==================
50 (default)           19.6                 about 1.7 million
1000                   1.2                  about 0.1 million
=====================  ===================  ==================

Raise ``poll_frequency_ms`` where pickup latency allows; the same cost applies per
processor instance. From 0.35.0 ``QueueProcessorConfig.idle_poll_ms`` with
``PostgresQueue(wake_notify=True)`` lowers the idle cost and keeps pickup fast (see
:doc:`processor`).

Querying stages across workflows
--------------------------------

``retrieve_stages`` and ``count_stages`` answer a ``StageCriteria`` on both backends.
The criteria filter on the stage's status, type and ``ref_id``, on the owning
workflow's application and id, on the start, end and scheduled times, and on
top-level keys of the stage context. Results come newest id first, at most
``page_size`` (1 to 500) per call. Pass the last id of one page as ``after_id`` to get
the next.

.. code-block:: python

    from stabilize import WorkflowStatus
    from stabilize.persistence.store import StageCriteria

    waiting = StageCriteria(
        statuses={WorkflowStatus.SUSPENDED},
        application="billing",
        context_contains={"env": "prod"},
        page_size=50,
    )
    page = store.retrieve_stages(waiting)
    total = store.count_stages(waiting)
    older = store.retrieve_stages(StageCriteria(statuses={WorkflowStatus.SUSPENDED}, after_id=page[-1].id))

A time window matches a stage only when that time is set. ``context_contains`` takes
scalar values (strings, numbers, booleans, ``None``) and refuses nested ones with
``ValueError``. On PostgreSQL the match is the JSONB containment operator. On SQLite it
is ``json_extract`` on a bound path. Each returned stage carries its tasks and a strong
reference to a summary of its workflow (the row of ``pipeline_executions``, without the
other stages). ``supported_criteria()`` names the fields a store honours.

A page filtered by status is read through the ``idx_stages_tenant_status_id`` index on
PostgreSQL. The stores do not create an index for ``context_contains``. Add a GIN index
on ``stage_executions (context)`` yourself if that filter carries most of your queries.

Listing workflows
-----------------

``retrieve_by_application``, ``retrieve_by_pipeline_config_id`` and
``get_all_pending_workflows`` return runs newest start first, runs that have not started
last, and ties in id order, the same on both backends. A ``WorkflowCriteria`` narrows the
list by status, by a start-time window (runs with no ``start_time`` are outside the window
unless ``include_unstarted=True``) and by ``pipeline_config_version``. ``page_size`` caps the
rows one call returns. To read the next page, pass the cursor of the last run you received:

.. code-block:: python

    from stabilize.persistence.store import WorkflowCriteria

    page = list(store.retrieve_by_application("billing", WorkflowCriteria(page_size=50)))
    while page:
        handle(page)
        after = WorkflowCriteria.cursor_after(page[-1])
        page = list(store.retrieve_by_application("billing", WorkflowCriteria(page_size=50, after=after)))

The cursor is an opaque string. A cursor written by another stabilize version raises
``ValueError``.

Definition version and hash
---------------------------

Every workflow row records where its definition came from. ``pipeline_config_id`` names the
definition, ``pipeline_config_version`` is the label the definition carried (``version`` in
the configuration passed to ``WorkflowLauncher.start``, or the ``pipeline_config_version``
argument of ``Workflow.create``), and ``pipeline_config_sha256`` is the SHA-256 of the
definition's canonical form, with ``pipeline_config_hash_alg`` naming that form.

The form is ``stabilize-canonical-json/1``. Keys are strings sorted by code point, separators
are compact, booleans are booleans and integers are exact, floats are written by ``repr``
with ``-0.0`` as ``0.0``, strings keep their characters, an ``Enum`` is its value, an aware
``datetime`` is ISO 8601 in UTC, ``Decimal``, ``UUID`` and ``bytes`` are tagged
``{"$type": ..., "$value": ...}``, tuples are lists and sets are sorted by their encoding.
A definition the form cannot express (a NaN, a naive ``datetime``, a non-string key, an
object) is stored with no digest and a warning. A launch is never refused for it.

The hash is computed on the object the caller passed, before storage. It is not reproducible
from the stored JSONB alone, because JSON does not keep the distinctions the form does
(``Decimal`` against string, tuple against list).

.. code-block:: python

    from stabilize.persistence.store import WorkflowCriteria

    v2 = WorkflowCriteria(pipeline_config_version="2")
    runs = list(store.retrieve_by_pipeline_config_id("nightly-build", v2))

``WorkflowStore.supported_workflow_criteria()`` names the criteria fields a store honours.
The older ``config_version`` column is unrelated to the definition. It is the fingerprint of
the ``HandlerConfig`` the processor ran with when the workflow started.

Upgrading to 0.34
-----------------

One migration rewrites every row of ``processed_messages``, and the fewer rows there are the
shorter the lock. Pruning shortens it only when it happens before ``mg-up``, and which command can do
that depends on the release you start from:

- **On 0.33.x**, run ``stabilize prune-processed`` with the release you have installed, before you
  install the new one.
- **Below 0.33.0** there is no ``prune-processed`` command. Go straight to ``mg-up``. It rewrites
  every row there is, and the lock lasts as long as that rewrite.

The ``prune-processed`` of 0.34.0 and later cannot do this step. It reads the tenancy mode first and
refuses a schema that ``mg-up`` has not yet brought to 0.34, with ``stabilize_tenancy does not exist in
this schema; run stabilize mg-up``. Up to 0.35.0 this section told every install to prune first and
did not say with which release (#120). After ``mg-up`` the new command works as usual.

That migration changes ``processed_at`` from ``TIMESTAMP`` to ``TIMESTAMPTZ`` without a ``USING`` clause.
PostgreSQL therefore reads the stored values in the session's zone. ``mg-up`` prints its zone
(``TimeZone: UTC``) and refuses to convert while a role or database setting names another
zone, because the engine processes may have written under it. Pass
``--assume-writer-timezone <zone>`` naming the zone those processes used and the conversion
runs under it. A host that owns its DDL sets ``TimeZone`` to its writers' zone and then runs
the same ``ALTER TABLE`` itself.

Stop every engine process first. A 0.33 process kept running across ``mg-up`` fails
its next read, because the shape of the rows it prepared changed under it. Start the
processes again only after ``mg-up`` prints OK.

**A single-tenant install coming from 0.30 to 0.33** (Provenance, Trace):

.. code-block:: bash

    stabilize mg-up --db-url "$DSN"
    stabilize mg-check-grants --role "$RUNTIME_ROLE" --db-url "$DSN"

``mg-up`` adds the tenant column and the mode record and keeps the schema in single-tenant
mode. Grant the runtime role ``SELECT ON stabilize_tenancy``. A grant ``ON ALL TABLES`` covers the
tables that existed when it ran. If yours ran before ``mg-up`` created this table, the engine refuses
each statement with ``TenancyModeError`` until you grant it. Nothing in the workflow
code changes. A row-level security setup of your own keeps working, and
``PoolOptions(tenant_setting=...)`` is available when you want the engine to set your
setting on each transaction.

**A fresh install with tenants** (Casebound):

.. code-block:: bash

    stabilize mg-up --db-url "$DSN"
    stabilize mg-tenancy enable --db-url "$DSN"
    stabilize mg-check-grants --role "$RUNTIME_ROLE" --db-url "$DSN"

Then your own migrations, with the policy from `The fence`_ if you keep policies, and
one processor per tenant with parts built with ``tenant="..."``. ``mg-tenancy enable`` works only
while every engine table is empty. Run it before the first workflow.

**A host that owns its DDL** (ci-conductor). Take the migration files from the package
with ``stabilize.cli.migrations.get_migration_files()``, or ``PostgresEventStore.setup_ddl()``
for the event tables alone. Apply them with your own tool and run ``mg-check-grants``.
When a table differs from what the engine expects, the first-use schema check names
the DDL to run. 0.34.0 adds ``task_executions.generation`` (``INTEGER NOT NULL DEFAULT 0``)
through the ``task_generation`` migration file, and ``stabilize_updated_at`` on the three
execution tables plus ``pipeline_executions.created_at_ms`` with the ``stabilize_activity``
triggers through the ``recovery_activity`` file. Apply both before the 0.34.0 processors start.

Tenancy mode
------------

Every engine table carries a ``stabilize_tenant`` column. A schema starts in
single-tenant mode. There the column is ``''`` on every row and the engine filters on
it without anyone noticing. In tenancy mode every store, queue and event store is
built for one tenant. It stamps that tenant on each row it writes and reads only rows
that carry it.

.. code-block:: bash

    stabilize mg-up --db-url "$DSN"
    stabilize mg-tenancy enable --db-url "$DSN"
    stabilize mg-tenancy status --db-url "$DSN"

``mg-tenancy enable`` and ``disable`` work only on a schema with no rows in any
engine table and with every shipped migration applied. Custom queue tables are found
by shape or named with ``--queue-table``. The command takes the ``mg-up`` lock and
changes nothing when a precondition fails. Stop every engine process before running
it and start them again afterwards. Converting a schema that holds data means
exporting it, recreating the schema in tenancy mode and importing. For a SQLite file,
pass a ``sqlite:///path`` URL.

.. code-block:: python

    store = PostgresWorkflowStore(dsn, tenant="acme")
    queue = PostgresQueue(dsn, tenant="acme")
    events = PostgresEventStore(dsn, tenant="acme")

A tenant is 1 to 64 characters from ``A-Z a-z 0-9 . : -``. In tenancy mode a part
built without a tenant is refused at its first statement with ``TenancyModeError``.
In single-tenant mode a part built with a tenant gets the same refusal. Parts carrying
different tenants cannot be combined in a ``QueueProcessor``, an ``Orchestrator`` or
``store.transaction(queue)``. A write that collides with a row another tenant owns
raises ``TenantMismatchError``.

The runtime role needs ``SELECT`` on ``stabilize_tenancy``, and ``mg-check-grants``
reports whether it has it. Never put a row-level security policy on that table. The
monitor takes ``--tenant NAME`` or ``--all-tenants``. In tenancy mode one of them is
required. With ``--all-tenants`` the monitor lists the workflows of every tenant and does not
open or change them. Start it with ``--tenant NAME`` for that.

In code, ``MonitorDataFetcher(store, queue)`` and ``run_monitor`` show the tenant of the store. Up to
0.41.0 they showed all tenants when none was given. For all of them pass ``every_tenant=True`` with a store
and a queue built with ``tenant="all-tenants"``. That name is reserved for this view, so do not give it to a
tenant of yours. A store that is bound to a tenant refuses ``every_tenant=True`` with ``TenantContextError``,
and ``queue.counts(every_tenant=True)`` on a queue that is bound to a tenant counts this tenant's messages
and logs a warning.

What tenants share
~~~~~~~~~~~~~~~~~~

Tenants in one schema share the database server, and one can slow another down:

* **Durable subscriptions wait for open transactions.** They read events in commit order (see
  :doc:`event_sourcing`), and an event is held back while an older writing transaction is open anywhere on the
  database server. One tenant's long transaction therefore delays the subscriptions of all tenants. No event
  is lost, and the ones held back arrive at the first poll after that transaction has ended. Workflows,
  ``WorkflowStream`` and the other reads of the event store do not wait. To limit the delay, set
  ``idle_in_transaction_session_timeout`` for the roles that write to the database.
* **A shared pool is shared.** Parts of several tenants in one process that use one pool compete for its
  connections, and a busy tenant can keep another one waiting. Run one process for each tenant, or give each
  tenant a pool of its own, when each needs a guaranteed share.
* **Migrations and tenancy changes** lock the tables for all tenants.

The fence
~~~~~~~~~

The fence covers writes. The engine adds the tenant to each statement it runs, and a store, queue or event
store returns the rows of its own tenant only. A role that may read the engine's tables can still select
another tenant's rows with SQL of its own. If your code reads these tables with the runtime role, add the
row-level security shown below.

In tenancy mode the engine sets the PostgreSQL setting ``stabilize.tenant`` on every
transaction it runs, with ``set_config(..., true)``, and ``mg-tenancy enable`` installs
a trigger named ``stabilize_tenant_fence`` on every engine table. The trigger refuses a
write when the setting is empty (SQLSTATE ``ST001``), when it differs from the row's
tenant (``ST002``), and when it is ``'*'`` from a role that is not a member of the table
owner (``ST003``). ``enable`` also adds the constraint ``stabilize_tenant_nonempty`` and
drops the ``''`` default. After that a 0.33 process or a hand-written insert cannot add
a row without a tenant. The engine refuses a connection that already carries
``stabilize.tenant`` from a hook, ``ALTER ROLE`` or ``ALTER DATABASE``, and refuses a
connection in autocommit mode, because the setting is transaction-local.

Your own writes to engine tables, for example a data fix, run as the table owner with
``SET LOCAL stabilize.tenant = '*'`` or as the tenant with ``SET LOCAL stabilize.tenant
= 'acme'``.

Row-level security on the same setting keeps SQL of your own to one tenant when it reads. Run this as the
owner for each engine table, after ``mg-tenancy enable``:

.. code-block:: sql

    ALTER TABLE stage_executions ENABLE ROW LEVEL SECURITY;
    CREATE POLICY engine_rows ON stage_executions USING (true) WITH CHECK (true);
    CREATE POLICY tenant_rows ON stage_executions AS RESTRICTIVE
        USING (stabilize_tenant = current_setting('stabilize.tenant', true)
               OR (current_setting('stabilize.tenant', true) = '*'
                   AND stabilize_is_table_owner('stage_executions'::regclass)));

PostgreSQL shows no row to a role that has a restrictive policy only, which is why there are two. The owner
is not subject to them. A statement of the runtime role that has not set ``stabilize.tenant`` finds no row.
This protects against a forgotten filter. It does not stop someone who can run any SQL as the runtime role,
because that role may set ``stabilize.tenant`` to another tenant. Give code you do not trust a role of its
own without rights on these tables.

``PoolOptions(tenant_setting="app.current_tenant")`` makes the engine set your own
setting to the tenant on each transaction as well, for policies written against it.
``enable`` refuses a schema with ``FORCE ROW LEVEL SECURITY`` on an engine table and a
database or role that already sets ``stabilize.tenant``.

A custom queue table needs a ``_dlq`` sibling with the shape of ``queue_messages_dlq``,
because the engine moves poison messages there. ``stabilize mg-queue-table NAME`` creates
both in the target schema. In tenancy mode it adds the fence to them. A second run
changes nothing.

On its first statement each store, queue and event store checks the shape of the
tables it uses and refuses with ``EngineSchemaError`` when a column, the fence or the
tenant default is wrong. The message is the DDL to run as the owner. ``mg-up`` keeps the
shape right. The check catches a schema changed by hand and a process started against
the wrong database.

A processor whose statements the fence refuses records the error as its ``fault``,
stops polling and leaves the message it was handling for a process built for the new
mode. It does not start again. Watch ``processor.fault`` and restart the service after
``mg-tenancy``.

On SQLite the fence is a set of triggers on every engine table, installed by
``mg-tenancy enable`` and by the engine when it creates a table in a tenancy-mode file.
They compare each row with ``stabilize_tenant()``, a function stabilize registers on
every connection it opens. A process binds one tenant per file. Two tenants on one
SQLite file therefore need two processes. The ``sqlite3`` shell has no
``stabilize_tenant()`` and cannot write to a tenancy-mode file. It can still ``DROP
TRIGGER``.

