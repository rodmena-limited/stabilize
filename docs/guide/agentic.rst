Agentic Workflows
=================

Stabilize ships a small set of **opt-in** building blocks for LLM-agent
systems. They are additive — existing workflows are unaffected — and layer on
top of the engine's durable, event-sourced execution so agent runs inherit
crash recovery, replay, and the full control-flow pattern set.

Four capabilities are covered here:

*  **Streaming** — consume a workflow's progress (and LLM tokens) live.
*  **Human-in-the-loop (HITL)** — pause for an approval and resume with a value.
*  **Fan-in reducers** — combine parallel branches instead of clobbering them.
*  **LLM toolkit** — a chat client, tool-calling, and a ReAct agent loop.

A complete, runnable program that uses all four (a multi-agent "software team"
that designs, writes, tests, reviews, and packages a small library, with a
chaos-recovery mode) lives in ``examples/agent_team/``.

Streaming Progress
------------------

Tasks can emit custom progress events, and a caller can consume them live via
:class:`~stabilize.WorkflowStream`.

When event sourcing is configured, ``emit_progress`` stores the event in the event store and publishes it to
the event bus. Without event sourcing it only publishes it, and only streams in the same process receive it.
Each stored event costs one database write. For the tokens of a model's answer, pass ``durable=False``, which
publishes to the bus only. If the store refuses a progress event, the engine logs a warning and the task goes on.

``follow`` with an ``event_store`` also yields what workers in other processes stored, within a second of the
commit, and it yields each stored event once. The callback form (``on_event``) and ``follow`` without a store
receive the events of their own process. With ``STABILIZE_ISOLATION_MODE=process``, a task's progress events
stay in the child process and reach no stream.

.. code-block:: python

   from stabilize import WorkflowStream, emit_progress

   # Inside a task's execute():
   def execute(self, stage):
       emit_progress(stage, "generating candidate", percent=10)
       ...
       emit_progress(stage, "done", percent=100)
       return TaskResult.success(outputs={...})

   # In the caller — callback form (non-blocking):
   stream = WorkflowStream(execution_id)
   stream.on_event(lambda item: print(item.data.get("message", "")))
   # ... run the workflow ...
   stream.close()

   # Or iterate live until the workflow ends:
   stream = WorkflowStream(execution_id, event_store=event_store)
   for item in stream.follow(include_history=True, timeout=30):
       print(item.source, item.event_type, item.data)

Each item is a :class:`~stabilize.StreamItem` with ``event_type``,
``entity_id``, ``workflow_id``, ``data``, ``sequence``, and ``source``
(``"replay"`` or ``"live"``). Progress events carry ``event_type ==
"custom.progress"``; lifecycle events (``stage.completed``,
``workflow.completed``, …) flow through the same stream.

``StreamItem.event_type`` is a string. The :class:`~stabilize.events.Event` objects of an event store and of the bus
carry an ``EventType`` there, and ``event.event_type.value`` is the string of the stream. Compare with the value
when a page shows the stored events first and then follows the stream.

Human-in-the-Loop Approvals
---------------------------

The :class:`~stabilize.ApprovalTask` suspends a stage until an approval signal
arrives, then routes on it. It wraps the engine's durable
``TaskResult.suspend()`` plus persistent signal buffering, so an approval sent
*before* the stage suspends is not lost, and the whole gate survives a crash.

.. code-block:: python

   from stabilize import ApprovalTask, approve, reject

   registry.register("approval", ApprovalTask)

   gate = StageExecution(
       ref_id="gate",
       type="approval",
       requisite_stage_ref_ids={"prepare"},
       tasks=[TaskExecution.create(
           name="wait", implementing_class="approval",
           stage_start=True, stage_end=True,
       )],
   )

   # ... the stage runs, suspends, and waits ...

   # A human (or another system) approves — the payload lands in the stage's
   # outputs under "approval":
   approve(queue, execution_id, gate.id, {"note": "ok"}, user="alice")
   # or: reject(queue, execution_id, gate.id, {"reason": "needs work"}, user="alice")

``user=`` is recorded as the actor on the ``stage.resumed`` event, so a run has a
durable record of who approved it; the payload dict is the approver's data and
reaches the task as ``outputs["approval"]``. Passing ``store=`` as well checks
that the stage belongs to the workflow you named, rejecting a mis-addressed
approval at the call site.

A suspended stage emits ``stage.suspended`` and its release emits
``stage.resumed``, so a wait on a human is visible in the event stream rather
than an unexplained gap.

By default a rejection is terminal; set
``context["approval_reject_continues"] = True`` to continue the pipeline
(``FAILED_CONTINUE``) instead. For custom suspend/resume tasks, use
:func:`~stabilize.send_signal` to deliver an arbitrary signal and
:func:`~stabilize.get_signal` inside ``execute`` to read which signal woke the
stage.

Declarative Fan-in Reducers
---------------------------

When several parallel branches write the same output key, a join stage sees one of the values, or the
joined list when the values are lists. Set ``output_reducers`` on the join stage to combine them:

.. code-block:: python

   from stabilize import StageExecution, JoinType

   gather = StageExecution(
       ref_id="gather",
       join_type=JoinType.AND,
       requisite_stage_ref_ids={"gen_1", "gen_2", "gen_3"},
       output_reducers={"candidate": "collect", "score": "sum"},
       tasks=[...],
   )

Each branch that produced ``candidate`` adds an entry to a list under that key, and the ``score``
values are summed. The built-in reducers are ``collect`` (also ``append``), ``extend``, ``sum``, ``max``,
``min``, ``merge``, ``first`` and ``last``. Register your own with :func:`~stabilize.register_reducer`. For
a key without a reducer the last value wins, as described in :doc:`data_flow`.

The worker that starts the join looks the reducer up. If it does not know the name, the join ends ``TERMINAL``
after its branches have run. From 0.43.0 ``Workflow.create`` logs a warning for a name that is not registered in its
process, with the closest known name. It does not refuse the workflow, because the workers may have
registered a reducer that the creating process has not.

A branch may have several stages. The reducer takes the value of the stage that leads into the join. When
that stage has no such output, it takes the value of the nearest stage before it that has one. A stage
counts once, even if two branches lead back to it, and a value that lies before another one on the same
branch is left out. A stage that the join names itself counts even when its split did not choose the join:

.. code-block:: text

   gen_1 (score=10) ── check_1 (no score) ──┐
                                            ├── gather: score = 30
   gen_2 (score=20) ── check_2 (no score) ──┘

Up to 0.41.0 only the stages that lead directly into the join were read, and ``gather`` had no reduced score
here. With ``STABILIZE_MERGE_STRICT=1`` two different scores also stopped the workflow as a conflict. A key
with a reducer is no longer checked for conflicts.

LLM Toolkit
-----------

``stabilize.llm`` is a dependency-light (standard-library only) toolkit for
LLM agents. It is **not** imported by the core engine, so it adds no cost to
workflows that do not use it. The client works with any server that offers
``/chat/completions`` in the OpenAI format, whichever company or machine runs
the model.

.. code-block:: python

   from stabilize.llm import LLMClient, LLMTask, AgentLoopTask, tool, ToolRegistry

   # Without base_url the client takes OPENAI_BASE_URL, without api_key OPENAI_API_KEY
   client = LLMClient(model="your-model", base_url="https://llm.example.com/v1")

   # A one-shot completion as a workflow task:
   registry.register("llm", LLMTask(client=client))

   # A tool-calling ReAct agent as a single durable task:
   @tool
   def get_weather(city: str) -> str:
       "Return the weather for a city."
       return lookup(city)

   tools = ToolRegistry().add(get_weather)
   registry.register("agent", AgentLoopTask(client=client, tools=tools))

:class:`~stabilize.llm.AgentLoopTask` runs a bounded model → tool-calls →
results → model loop inside one task execution (capped by
``max_iterations``).

A processor stores the conversation on the stage's row after each answer of the model and after each tool
call. If the worker is lost, the next run goes on from the last stored step. The engine cannot know whether a
tool call that was interrupted took effect, so it makes that one call again with the same arguments. Give a
tool with side effects an idempotency key of its own. ``max_iterations`` counts over all runs. When the
workflow is canceled, the loop stops before its next step. The stored conversation is deleted when the task
ends or its stage is run again.

The steps are not stored in an in-memory SQLite database, with ``STABILIZE_ISOLATION_MODE=process``, or for
loops that one task runs at the same time. There, a lost worker means that the loop starts again from the
beginning, as it did before 0.42.0. A loop that runs inside a tool belongs to that tool call.

The ``@tool`` decorator generates an OpenAI-style JSON schema from the
function signature and docstring; :class:`~stabilize.llm.ToolRegistry`
dispatches the model's tool calls back to your functions.

When the endpoint answers 408, 429 or 5xx, or the connection fails, the client raises
``LLMUnavailableError`` and the engine runs the task again, after the ``Retry-After`` seconds if the
answer names them. A refused request, such as a 400 or a 401, raises ``LLMRequestError`` and ends the
task as ``TERMINAL``. An ``AgentLoopTask`` that has already called a tool also ends as ``TERMINAL``
when the endpoint becomes unavailable.

.. note::

   Give the client its key in ``OPENAI_API_KEY`` and do not write it into the code. The example in
   ``examples/agent_team/`` reads the same variables and falls back to offline
   stubs when it is unset.

See Also
--------

*  :doc:`event_sourcing` — the durable log the streaming surface consumes.
*  :doc:`flow_control` — joins, suspend/resume signals, and dynamic routing
   that these features build on.
