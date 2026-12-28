Stabilize Documentation
=======================

.. image:: https://img.shields.io/pypi/v/stabilize.svg
   :target: https://pypi.org/project/stabilize/
   :alt: PyPI Version

**Stabilize** is a durable workflow engine for Python that runs inside your own process. A workflow is a graph of stages, and the engine stores each step in SQLite or PostgreSQL. After a crash the workflow goes on from the last step that was stored.

Key Features
------------

*   **Durable steps**: A step's new state and the message for the next step are committed in one transaction. :doc:`guide/stability` lists the cases in which a task can still run more than once.
*   **Concurrency control**: Optimistic locking on stages, tasks and workflows, and limits on parallel stages and workflows.
*   **Parallel branches**: Splits, joins, and instances that are created while the workflow runs.
*   **Two databases**: SQLite for development and small installations, PostgreSQL for several workers.
*   **Resilience**: Retries, timeouts, circuit breakers and bulkheads.
*   **Structured errors**: Error codes, and rules that decide which errors are retried.
*   **Event sourcing**: An event log with replay, projections and subscriptions, when you turn it on.
*   **28 workflow patterns**: 28 of the 43 control-flow patterns of van der Aalst et al., including OR-split/join, discriminator, N-of-M, deferred choice, milestones, mutex, signals, multi-instance, and structured loops.
*   **Agentic building blocks**: Progress streaming, human approvals, fan-in reducers, and an LLM agent loop with tools (see :doc:`guide/agentic`).
*   **Tenants**: Several tenants in one PostgreSQL schema, with triggers that refuse a write for the wrong tenant (see :doc:`guide/persistence`).

.. toctree::
   :maxdepth: 2
   :caption: User Guide

   guide/getting_started
   guide/core_concepts
   guide/tasks
   guide/worker_permissions
   guide/data_flow
   guide/flow_control
   guide/persistence
   guide/processor
   guide/resilience
   guide/error_handling
   guide/event_sourcing
   guide/query_budget
   guide/agentic
   guide/stability

.. toctree::
   :maxdepth: 2
   :caption: Examples

   examples/simple_pipeline
   examples/parallel_processing
   examples/shell_commands
   examples/http_requests

.. toctree::
   :maxdepth: 2
   :caption: API Reference

   api/models
   api/handlers
   api/persistence
   api/tasks
   api/queue
   api/events
   api/agentic

Indices and tables
==================

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
