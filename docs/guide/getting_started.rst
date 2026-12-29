Getting Started
===============

Installation
------------

Stabilize requires Python 3.11 or later.

.. code-block:: bash

    pip install stabilize

For PostgreSQL support:

.. code-block:: bash

    pip install stabilize[postgres]

This installs ``psycopg``, which loads PostgreSQL's client library ``libpq`` from the system. Slim container images
do not contain it, and ``import psycopg`` then fails with ``no pq wrapper available``. In a Debian or Ubuntu image,
install it first:

.. code-block:: bash

    apt-get update && apt-get install -y --no-install-recommends libpq5

On Alpine and Fedora the package is called ``libpq``.

A PostgreSQL database needs two commands before the first workflow. The first creates stabilize's tables.
The second creates ``rc_circuit_breakers``, where the workers share the state of their circuit breakers:

.. code-block:: bash

    stabilize mg-up --db-url "$DSN"
    RC_DB_DSN="$DSN" resilient-circuit-cli pg-setup --yes

``mg-up`` also reads the URL from ``MG_DATABASE_URL``, and ``resilient-circuit-cli`` reads ``RC_DB_DSN`` only.
If your workers connect with another role than ``$DSN``, add ``--grant-to`` with that role to the second command.
For the role that owns the table the command refuses the option. A worker uses the second table when
``MG_DATABASE_URL`` is in its environment. If you do not set that variable for the workers, each keeps the
state for itself and you can leave the second command out (see :doc:`resilience`).

Quick Start
-----------

Create a simple "Hello World" workflow.

.. code-block:: python

    from stabilize import (
        Workflow, StageExecution, TaskExecution,
        SqliteWorkflowStore, SqliteQueue, QueueProcessor, Orchestrator,
        Task, TaskResult, TaskRegistry,
    )

    # 1. Define a Task
    class HelloTask(Task):
        def execute(self, stage: StageExecution) -> TaskResult:
            name = stage.context.get("name", "World")
            return TaskResult.success(outputs={"greeting": f"Hello, {name}!"})

    # 2. Setup Infrastructure
    store = SqliteWorkflowStore("sqlite:///:memory:", create_tables=True)
    queue = SqliteQueue("sqlite:///:memory:", table_name="queue_messages")
    queue._create_table()

    # 3. Register Tasks and Create Processor
    registry = TaskRegistry()
    registry.register("hello", HelloTask)

    processor = QueueProcessor(queue, store=store, task_registry=registry)

    orchestrator = Orchestrator(queue, store=store)

    # 4. Create & Run Workflow
    workflow = Workflow.create(
        application="demo",
        name="Hello",
        stages=[
            StageExecution(
                ref_id="1",
                type="hello",
                name="Greet",
                tasks=[TaskExecution.create("Run", "hello", stage_start=True, stage_end=True)],
                context={"name": "Stabilize"},
            )
        ]
    )

    store.store(workflow)
    orchestrator.start(workflow)
    processor.process_all(timeout=5.0)

    # 5. Check Result
    result = store.retrieve(workflow.id)
    print(result.stages[0].outputs["greeting"])
    # Output: Hello, Stabilize!

Next Steps
----------

*  **Enable event sourcing** for audit trails and replay — see :doc:`event_sourcing`.
*  Explore **built-in tasks**: ``ShellTask``, ``HTTPTask``, ``PythonTask``, ``DockerTask`` — see :doc:`tasks`.
*  Learn about **parallel stages** and **DAG execution** — see :doc:`core_concepts`.
