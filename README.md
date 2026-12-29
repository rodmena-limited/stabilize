# Stabilize

Stabilize is a durable workflow engine for Python. You describe work as a
directed graph of stages, and the engine runs it, in parallel where the graph
allows. It stores each step in a database, and after a crash the workflow goes on
from the last step that was stored. With event sourcing on, it also records the
state transitions for audit and replay. It runs embedded in your process on
SQLite, or against PostgreSQL for deployments with several workers. There is no
separate server or scheduler to operate.

It suits **agentic systems** well, because LLM agents run for a long time, make
expensive external calls, loop and wait on humans. Stabilize rebuilds lost work
from the stored state, and it records each message it has handled, so that a
message delivered again is not handled again. A task can still run more than once,
for example when a worker dies after the task's side effect and before its result
is stored. [Stability and delivery guarantees](https://stabilize.readthedocs.io/en/latest/guide/stability.html)
lists these cases. Give a task with side effects an idempotency key.

This document is organised around building agentic workflows, from a single model
call to a multi-agent system, but the same primitives apply to any pipeline.

## Build with your coding agent

Stabilize ships its own complete reference for AI coding agents. If you work with
Claude Code, Cursor, Copilot, or any LLM coding assistant, you don't need to
teach it the API — point it at the built-in reference and describe what you want:

```bash
pip install stabilize
stabilize prompt > stabilize.md      # a self-contained guide, written for coding agents
```

Then ask your agent, for example:

> Read `stabilize.md`, then build a workflow where three agents research a
> question in parallel, their findings are gathered, a reviewer scores the
> result and loops back if confidence is low, and a human approves before it is
> saved. Stream progress as it runs.

The reference documents the whole API — DAG construction, the built-in tasks, the
control-flow patterns, and the agentic toolkit (tool-calling LLM agents,
human-in-the-loop approvals, live streaming, and fan-in reducers) — with runnable
templates.

The rest of this README walks through the same concepts by hand, so you
understand what your agent is building.

## Why Stabilize

**Steps are durable.** Each step commits the new workflow state and the message
that continues the workflow in one database transaction. When a process is
killed, its open transaction is rolled back and its message is delivered again
after the message's lock has run out. A stage that had finished does not run
again, and an agent keeps the model calls it has already paid for.

A message can still be lost, for example when somebody deletes it from the queue.
Recovery then rebuilds it from the stored state. You turn recovery on: call
`recover_on_startup(store, queue)` at boot, or set `recover_on_start=True` or
`recovery_interval_seconds=...` on the processor. It leaves a workflow alone that
has had no activity for `recovery_max_age_hours` (24 by default). Raise this if
your workflows wait longer.

**Control flow goes beyond fan-out and fan-in.** Stabilize implements 28 of the
43 control-flow patterns of van der Aalst et al. A stage can proceed when *k of n*
branches finish or when the *first* one does. There is mutual exclusion, there are
milestones and deferred choices, and a task can jump back to an earlier stage to
form a bounded loop. The [flow control guide](https://stabilize.readthedocs.io/en/latest/guide/flow_control.html)
names the patterns it has and those it does not have.

**A toolkit for agents is included.** It has a chat client for any
server that speaks the OpenAI chat format, a tool-calling agent that runs as one task and stores its steps,
approvals that survive restarts, progress streaming, and reducers that combine
the results of parallel branches.

**It is a library.** Import it, point it at a SQLite file, and run.

## Installation

```bash
pip install stabilize            # SQLite backend
pip install stabilize[postgres]  # add PostgreSQL support
pip install stabilize[all]       # all optional features
```

Requires Python 3.11 or newer.

`stabilize[postgres]` installs `psycopg`, which loads PostgreSQL's client library `libpq` from the system. Slim
container images do not contain it, and `import psycopg` then fails with `no pq wrapper available`. Install the
package `libpq5` on Debian and Ubuntu, or `libpq` on Alpine and Fedora.

A workflow definition is code. Whoever may write one can run commands with the
rights of the worker. From 0.42.0 the built-in tasks ask their worker before they
use its files, its environment, a private host or a privileged container
([worker permissions](https://stabilize.readthedocs.io/en/latest/guide/worker_permissions.html)).

## Core concepts

A **workflow** is a set of **stages** connected by dependencies. Each stage runs
one or more **tasks** — the unit where your code executes. A task returns a
`TaskResult` (success, failure, suspend, or a jump to another stage) and may
read from and write to the stage's `context` and `outputs`; a stage's outputs
flow to its descendants.

Three objects run a workflow:

- a **store** (`SqliteWorkflowStore` / `PostgresWorkflowStore`) holds durable
  state;
- a **queue** (`SqliteQueue` / `PostgresQueue`) holds pending work; and
- a **`QueueProcessor`** polls the queue and dispatches messages to handlers,
  while an **`Orchestrator`** submits workflows to it.

Tasks are looked up by name through a `TaskRegistry`. You register the tasks your
workflow uses; the processor registers the built-in handlers for you.

## Building agentic workflows

The examples below use the built-in LLM toolkit. Its client works with any server
that offers `/chat/completions` in the OpenAI format, whichever company or machine
runs the model. The address comes from `base_url` or `OPENAI_BASE_URL`, and the key
from `OPENAI_API_KEY`. Do not write a key into the code.

### Simple: a single model call

The smallest useful agent is one stage that calls a model. `LLMTask` reads a
prompt from the stage context and writes the completion to the stage outputs.

```python
from stabilize import (
    Workflow, StageExecution, TaskExecution, TaskRegistry,
    SqliteWorkflowStore, SqliteQueue, QueueProcessor, Orchestrator,
)
from stabilize.llm import LLMClient, LLMTask

client = LLMClient(model="your-model", base_url="https://llm.example.com/v1")

store = SqliteWorkflowStore("sqlite:///agent.db", create_tables=True)
queue = SqliteQueue("sqlite:///agent.db")
queue._create_table()

registry = TaskRegistry()
registry.register("llm", LLMTask(client=client))

workflow = Workflow.create(
    application="demo",
    name="One-shot answer",
    stages=[
        StageExecution(
            ref_id="answer",
            type="llm",
            name="Answer",
            context={"prompt": "In one sentence, what is a token bucket rate limiter?"},
            tasks=[TaskExecution.create(
                name="answer", implementing_class="llm",
                stage_start=True, stage_end=True,
            )],
        ),
    ],
)

processor = QueueProcessor(queue, store=store, task_registry=registry)
orchestrator = Orchestrator(queue, store=store)

store.store(workflow)
orchestrator.start(workflow)
processor.process_all(timeout=60)

result = store.retrieve(workflow.id)
print(result.stages[0].outputs["completion"])
```

`process_all` runs the workflow to completion synchronously, which is convenient
for scripts and tests. In a service you would call `processor.start()` and let
it run in the background.

If a handler raises during `process_all` (for example the database is briefly
unavailable), the message is rescheduled by `config.retry_delay` (15 s by
default) and the exception is raised to your code. A later `process_all` call
delivers it again; `processor.start()` does this for you.

### Mid-level: a tool-using agent with human approval

Real agents use tools and often need a human to sign off before an action takes
effect. `AgentLoopTask` runs a full ReAct loop — the model calls tools, reads the
results, and calls more tools until it produces an answer — inside a single
task. A processor stores the conversation after each step, and another worker
goes on from there when the first one is lost. `ApprovalTask` suspends the workflow until an approval arrives; the
suspension is persisted, so the workflow can wait for minutes or days, and
survives a restart.

Tools are ordinary functions. The `@tool` decorator derives a JSON schema from
the signature and docstring so the model knows how to call them.

```python
from stabilize import (
    Workflow, StageExecution, TaskExecution, TaskRegistry,
    SqliteWorkflowStore, SqliteQueue, QueueProcessor, Orchestrator,
    ApprovalTask, approve, WorkflowStatus,
)
from stabilize.llm import LLMClient, AgentLoopTask, ToolRegistry, tool


@tool
def account_balance(user_id: str) -> str:
    """Return the current balance for a user id."""
    return lookup_balance(user_id)


client = LLMClient(model="your-model", base_url="https://llm.example.com/v1")
tools = ToolRegistry().add(account_balance)

store = SqliteWorkflowStore("sqlite:///agent.db", create_tables=True)
queue = SqliteQueue("sqlite:///agent.db")
queue._create_table()

registry = TaskRegistry()
registry.register("agent", AgentLoopTask(client=client, tools=tools))
registry.register("approval", ApprovalTask)

workflow = Workflow.create(
    application="demo",
    name="Agent with approval",
    stages=[
        StageExecution(
            ref_id="agent", type="agent", name="Look up balance",
            context={"prompt": "What is user u_42's balance? Use the tool, then state it."},
            tasks=[TaskExecution.create(
                name="a", implementing_class="agent",
                stage_start=True, stage_end=True)],
        ),
        StageExecution(
            ref_id="approve", type="approval", name="Human sign-off",
            requisite_stage_ref_ids={"agent"},
            tasks=[TaskExecution.create(
                name="ap", implementing_class="approval",
                stage_start=True, stage_end=True)],
        ),
    ],
)

processor = QueueProcessor(queue, store=store, task_registry=registry)
orchestrator = Orchestrator(queue, store=store)

store.store(workflow)
orchestrator.start(workflow)

# Run until the approval gate suspends.
processor.process_all(timeout=90)

gate = next(s for s in store.retrieve(workflow.id).stages if s.ref_id == "approve")
assert gate.status == WorkflowStatus.SUSPENDED

# ... later, when a human decides ...
approve(queue, workflow.id, gate.id, {"note": "looks right"}, user="alice")
processor.process_all(timeout=30)   # resumes and finishes
```

`user=` is recorded as the actor on the resulting `stage.resumed` event, so the
run has a durable answer to "who approved this". The payload dict is the
approver's data and reaches the task as `outputs["approval"]`; pass `store=` as
well and a stage id belonging to a different workflow is rejected at the call
site instead of asynchronously.

To watch the agent work as it runs, subscribe to the workflow's event stream.
Tasks emit progress with `emit_progress`, and lifecycle events are published
automatically:

```python
from stabilize import WorkflowStream

stream = WorkflowStream(workflow.id)
stream.on_event(lambda item: print(item.event_type, item.data.get("message", "")))
```

### Complex: a multi-agent research analyst

Larger agentic systems combine parallelism, quorums, races, loops, human gates,
and sub-workflows. The `examples/research_analyst/` project is a complete,
runnable example that does all of this: a planner decomposes a question; three
tool-using agents research the parts in parallel; the workflow proceeds once a
quorum of them finishes; two reviewers race and the first verdict wins; a router
loops back to refine when confidence is low; a human approves; and a child
workflow writes the report.

```
                 ┌── researcher 0 (ReAct + tools) ─┐
   plan ─────────┼── researcher 1 (ReAct + tools) ─┤  proceed on 2 of 3,
 (planner)  ▲    └── researcher 2 (ReAct + tools) ─┘  gather findings
            │                                             │
            │                                             ▼
            │                                        synthesize
            │                          ┌── review A ─┐        │
            │                          └── review B ─┘ first  ▼
            │                                    verdict → router
            └──────── loop back to refine ───────────┘  │ accept
                                                         ▼
                                          human approval → report (sub-workflow)
```

Each advanced behaviour is a property on a stage or a return value from a task.
A join that fires when a quorum finishes, gathering each branch's output into a
list:

```python
StageExecution(
    ref_id="synthesize",
    join_type=JoinType.N_OF_M,
    join_threshold=2,
    requisite_stage_ref_ids={"researcher_0", "researcher_1", "researcher_2"},
    output_reducers={"finding": "collect"},   # combine, don't overwrite
    tasks=[...],
)
```

A join that fires on the first upstream to complete:

```python
StageExecution(
    ref_id="router",
    join_type=JoinType.DISCRIMINATOR,
    requisite_stage_ref_ids={"review_a", "review_b"},
    tasks=[...],
)
```

A bounded loop — the router jumps back to an earlier stage to refine, carrying
feedback with it:

```python
class Router(Task):
    def execute(self, stage):
        if stage.context["confidence"] < 0.85 and passes_remaining(stage):
            return TaskResult.jump_to("plan", context={"feedback": "tighten the numbers"})
        return TaskResult.success()
```

A child workflow, run and awaited as a single stage, via `SubWorkflowTask`.

The example is verified end to end against a real model, including a `--chaos`
mode that kills the worker mid-run and lets recovery finish the job. See
`examples/research_analyst/README.md` for the full walkthrough and a feature map.
`examples/agent_team/` is a second complete example: a team of coding agents that
build and test a small library.

## Durability, and why it matters for agents

Each handler commits three things in one transaction: the updated stage or task
state, the message that advances the workflow, and a deduplication record. If the
process dies before the commit, none of them is stored and the message is
delivered again. If it dies after the commit, the next message is already in the
queue. A task's own side effects are outside this transaction, so a task that was
interrupted runs again. `WorkflowRecovery` compares the stored state with the
queue and pushes the messages that are missing.

```python
from stabilize.queue.processor.config import QueueProcessorConfig

config = QueueProcessorConfig(recover_on_start=True)
processor = QueueProcessor(queue, config=config, store=store, task_registry=registry)
processor.start()   # interrupted workflows resume automatically
```

An agent loop is stored step by step from 0.42.0. When the machine reboots after
forty tool calls, the next worker goes on with the model call or the tool call
that was interrupted, and makes only this one again. The
[guide](https://stabilize.readthedocs.io/en/latest/guide/agentic.html) names the
cases in which the steps are not stored. With the event log you can also rebuild
the state of a run at an earlier point in time.

## Agentic building blocks

All of the following are additive and opt-in.

**LLM toolkit** (`stabilize.llm`). `LLMClient` speaks the OpenAI chat
format. `LLMTask` is a one-shot call; `AgentLoopTask` is a bounded ReAct
tool-calling loop. `@tool` and `ToolRegistry` turn functions into model tools and
dispatch the model's calls back to them. The toolkit is standard-library only and
is never imported by the core engine.

**Human-in-the-loop** (`stabilize.hitl`). `ApprovalTask` plus `approve`, `reject`,
`send_signal`, and `get_signal` wrap the engine's durable suspend-and-signal
machinery. A gate can wait indefinitely and survives restarts.

**Streaming** (`stabilize.streaming`). `WorkflowStream` reads a workflow's events
live or from the event store, and `emit_progress` lets a task report progress or
tokens. With an event store, a stream also receives what workers in other
processes reported. Without one it receives the events of its own process.

**Fan-in reducers** (`stabilize.reducers`). Set `output_reducers` on a join stage
to combine what parallel branches wrote under one key with `collect`, `sum`,
`merge` or a function you register. Without a reducer the last value wins.

## Built-in tasks

Stabilize is not only for LLM work; it ships tasks for the operations pipelines
usually need, and you can add your own by subclassing `Task`.

- `ShellTask` — run a shell command with a timeout, environment, and working
  directory.
- `HTTPTask` — HTTP requests with JSON handling, authentication, file
  upload/download, retries, and SSRF guards.
- `PythonTask` — run a Python callable.
- `DockerTask`, `SSHTask` — containers and remote hosts.
- `SubWorkflowTask` — run a child workflow as a stage.

```python
from stabilize import ShellTask, HTTPTask

registry.register("shell", ShellTask)
registry.register("http", HTTPTask)

# Stage context configures the task:
{"command": "pytest -q", "cwd": "/app", "timeout": 300}
{"url": "https://api.example.com/data", "parse_json": True}
```

## General workflows

The same graph model expresses ordinary pipelines. Stages with a shared
dependency run in parallel; a stage waits for all of its requisites unless you
choose a different join.

```python
#     setup
#    /     \
#  test    lint
#    \     /
#    deploy

Workflow.create(application="ci", name="pipeline", stages=[
    StageExecution(ref_id="setup",  type="shell", name="Setup",  ...),
    StageExecution(ref_id="test",   type="shell", name="Test",   requisite_stage_ref_ids={"setup"}, ...),
    StageExecution(ref_id="lint",   type="shell", name="Lint",   requisite_stage_ref_ids={"setup"}, ...),
    StageExecution(ref_id="deploy", type="shell", name="Deploy", requisite_stage_ref_ids={"test", "lint"}, ...),
])
```

Tasks can preserve progress across transient-error retries by attaching a
`context_update`, which is merged into the stage context before the next attempt:

```python
raise TransientError("rate limited", retry_after=30,
                     context_update={"processed_items": done + 10})
```

## Persistence and operations

**SQLite** needs no setup; the schema is created and migrated in place. For
higher single-node concurrency, opt into WAL:

```bash
export STABILIZE_SQLITE_JOURNAL_MODE=WAL
```

**PostgreSQL** is applied with the CLI:

```bash
stabilize mg-up --db-url postgres://user:pass@host:5432/dbname
stabilize mg-status --db-url postgres://user:pass@host:5432/dbname
```

Workers that have `MG_DATABASE_URL` in their environment share the state of their circuit breakers in the
table `rc_circuit_breakers`. A second command creates it, and `mg-up` prints it while the table is missing:

```bash
RC_DB_DSN=postgres://user:pass@host:5432/dbname resilient-circuit-cli pg-setup --yes
```

If the workers connect with another role than this URL, add `--grant-to` with that role. For the role that owns
the table the command refuses the option.

`mg-up` runs [migretti](https://pypi.org/project/migretti/) (`mg verify`, then `mg apply`)
on the migration files shipped in the package, and migretti records them in `_migrations`
in the target schema. On a database set up by stabilize 0.33.1 or earlier, the first
`mg-up` records the existing history in migretti without running the SQL again and leaves
the old `stabilize_migrations` table in place. A schema that has stabilize's tables and no
migration history is adopted: `mg-up` matches the catalog against the migrations' SQL,
records the migrations already in place without running them, and applies the rest.
Concurrent runs against one database wait for each other, up to `--lock-timeout` seconds
(default 900).

From 0.40.0 the engine makes fewer round trips to PostgreSQL. A transaction's `BEGIN` travels
with its first statement, and a stage or a workflow is loaded in one round trip. One more stage
in a chain costs about 50 round trips, and 0.39.0 took about 105. From 0.42.0 `BEGIN` travels
alone again where the server answers within 0.3 ms, because it is faster there.
`STABILIZE_PG_PIPELINE=0` sends each statement in a round trip of its own
([query budget](https://stabilize.readthedocs.io/en/latest/guide/query_budget.html)).

A project whose own migretti history is in the same schema as stabilize's tables keeps
stabilize's history apart with `--history-schema` (the tables stay where they are):

```bash
stabilize mg-up --db-url postgres://user:pass@host:5432/dbname --history-schema stabilize_history
```

Later runs find that schema without the flag. The CLI reads a URL as libpq does, so a
query parameter such as `?dbname=` wins over the same part of the URL.

By default tables land in the connection's default schema (usually `public`).
To keep stabilize's tables in a dedicated schema, add `?schema=` to the URL
(or set `MG_SCHEMA`, or a `schema:` key under `database:` in the file named by `--config`) —
`mg-up` creates the schema if missing and applies everything into it:

```bash
stabilize mg-up --db-url "postgres://user:pass@host:5432/dbname?schema=stabilize"

# Point the runtime at the same schema via a search_path option in the DSN:
# postgres://user:pass@host:5432/dbname?options=-csearch_path%3Dstabilize
```

Don't name the schema after the connecting role: with role `stabilize` and schema `stabilize`,
PostgreSQL's default `search_path` (`"$user", public`) searches that schema before `public` for
every unqualified name, and another project's migretti reads stabilize's history as its own.
`mg-up` refuses the combination.

To move an existing install out of `public`, run the script below once, then run
`mg-up` with `?schema=stabilize` and use the schema-qualified URLs above from then on.
If your own project has a table with one of these names in `public` (`events` and
`snapshots` are common), take it out of the list first.

```sql
CREATE SCHEMA IF NOT EXISTS stabilize;
DO $$ DECLARE t text;
BEGIN
  FOR t IN SELECT table_name FROM information_schema.tables
           WHERE table_schema = 'public' AND (table_name LIKE 'stabilize%'
              OR table_name IN ('pipeline_executions','stage_executions','task_executions',
                                'queue_messages','queue_messages_dlq','processed_messages',
                                'stage_claims','workflow_signals','events','snapshots',
                                'event_subscriptions','task_leases'))
  LOOP EXECUTE format('ALTER TABLE public.%I SET SCHEMA stabilize', t);
  END LOOP;
END $$;
```

**Event sourcing** is one call, after which the engine records the state
transitions of workflows, stages and tasks as events:

```python
from stabilize.events import configure_event_sourcing, SqliteEventStore

configure_event_sourcing(SqliteEventStore("sqlite:///events.db", create_tables=True))
```

**Monitoring.** `stabilize monitor` opens a live terminal dashboard of running
workflows and queue depth. `p` pauses the selected workflow, `r` resumes it and `c`
cancels it after asking for a reason. Enter shows its details.

## Documentation, examples, tests

- Guides: `docs/guide/` (getting started, tasks, data flow, flow control,
  persistence, resilience, event sourcing, agentic workflows).
- Runnable examples: `examples/` — including `research_analyst/` and
  `agent_team/` for complex agentic workflows, and smaller examples for shell,
  HTTP, SSH, Docker, event sourcing, and dynamic routing.

```bash
pytest tests/ -v            # full suite (PostgreSQL tests require Docker)
pytest tests/ -v -k sqlite  # SQLite only
```

## License

Apache 2.0
