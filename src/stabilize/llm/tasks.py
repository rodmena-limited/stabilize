"""LLM tasks: a plain chat task and a ReAct tool-calling agent loop.

Built on the engine's existing primitives so they inherit its durability:
- :class:`LLMTask` calls the model once and returns the completion.
- :class:`AgentLoopTask` runs a bounded ReAct loop (model -> tool calls ->
  results -> model ...) inside a single task execution and stores each step,
  so that another worker can go on from the last one.

The model client is injectable (constructor or the ``LLMTask.build_client``
hook), and it works with any server that speaks the OpenAI chat format.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

from stabilize.errors import is_transient
from stabilize.llm.client import ChatMessage, LLMClient
from stabilize.llm.stage_client import StoredKeyError, client_of_stage, without_key
from stabilize.tasks.loop_steps import AGENT_LOOP_KEY, open_loop
from stabilize.tasks.result import TaskResult
from stabilize.tasks.worker_policy import GuardedTask

if TYPE_CHECKING:
    from stabilize.llm.tools import ToolRegistry
    from stabilize.models.stage import StageExecution
    from stabilize.tasks.loop_steps import OpenLoop
    from stabilize.tasks.worker_policy import WorkerPolicy


class LLMTask(GuardedTask):
    """Call an LLM once with a prompt/messages and return the completion.

    Context keys (all optional unless noted):
    - ``prompt`` (str): user prompt. Required unless ``messages`` is given.
    - ``system`` (str): system prompt.
    - ``messages`` (list): full message list (overrides prompt/system).
    - ``model`` (str): model id (else the injected client's model).
    - ``api`` (str), ``base_url`` (str): as for :class:`LLMClient`, for a task without a client of its
      own. A private host has to be listed by the worker in ``STABILIZE_TASK_PRIVATE_HOSTS``, unless it is
      the endpoint in the worker's environment. The worker's API key goes to that endpoint and to the
      provider that issued it, and to no other ``base_url``.
    - ``temperature`` (float): sampling temperature.
    - ``output_key`` (str): outputs key for the completion (default
      ``"completion"``).

    Outputs: ``{output_key: <text>, "llm_raw": <provider response>}``.

    A transient error of the client is raised, and the engine runs the task again. Any other error
    ends the task as TERMINAL.
    """

    aliases: ClassVar[list[str]] = ["llm", "chat"]

    def __init__(self, client: LLMClient | None = None, *, policy: WorkerPolicy | None = None) -> None:
        super().__init__(policy=policy)
        self._client = client

    def build_client(self, stage: StageExecution) -> LLMClient:
        """Return the LLM client, from the constructor or from an override that builds one from the context."""
        if self._client is not None:
            return self._client
        return client_of_stage(stage.context, self.worker_policy())

    def _messages(self, stage: StageExecution) -> list[ChatMessage]:
        raw = stage.context.get("messages")
        if raw:
            return [ChatMessage(**m) if isinstance(m, dict) else m for m in raw]
        messages: list[ChatMessage] = []
        system = stage.context.get("system")
        if system:
            messages.append(ChatMessage(role="system", content=system))
        prompt = stage.context.get("prompt")
        if not prompt:
            raise ValueError(f"{type(self).__name__} needs 'prompt' or 'messages' in context")
        messages.append(ChatMessage(role="user", content=prompt))
        return messages

    def execute(self, stage: StageExecution) -> TaskResult:
        try:
            client = self.build_client(stage)
            response = client.chat(
                self._messages(stage),
                temperature=stage.context.get("temperature"),
            )
        except StoredKeyError as e:
            return TaskResult.terminal(error=str(e), context=without_key(stage.context))
        except Exception as e:
            if is_transient(e):
                raise
            return TaskResult.terminal(error=f"LLM call failed: {e}")

        output_key = stage.context.get("output_key", "completion")
        return TaskResult.success(outputs={output_key: response.content, "llm_raw": response.raw})


class Conversation:
    """What an agent loop has said and done so far, with the tool calls that still wait for an answer."""

    def __init__(self, messages: list[ChatMessage]) -> None:
        self.messages = messages
        self.invocations: list[dict[str, Any]] = []
        self.iterations = 0
        self.waiting: list[dict[str, Any]] = []

    @classmethod
    def restored(cls, state: dict[str, Any]) -> Conversation:
        talk = cls([ChatMessage(**message) for message in state["messages"]])
        talk.invocations = state["invocations"]
        talk.iterations = state["iterations"]
        talk.waiting = state["waiting"]
        return talk

    def state(self) -> dict[str, Any]:
        return {
            "messages": [message.to_dict() for message in self.messages],
            "invocations": self.invocations,
            "iterations": self.iterations,
            "waiting": self.waiting,
        }

    def answered(self, call: dict[str, Any], name: str, text: str) -> None:
        self.invocations.append({"tool": name, "result": text})
        self.messages.append(ChatMessage(role="tool", content=text, tool_call_id=call.get("id", ""), name=name))
        self.waiting = self.waiting[1:]


class AgentLoopTask(LLMTask):
    """A bounded ReAct tool-calling loop inside one task execution.

    Each iteration: send the conversation (plus tool schemas) to the model;
    if it returns tool calls, dispatch them via the :class:`ToolRegistry`,
    append the results, and loop; otherwise return the final answer. Bounded
    by ``max_iterations`` so a misbehaving model cannot loop forever.

    Provide the tools by passing a ``ToolRegistry`` to the constructor or by
    overriding :meth:`build_tools`.

    Context keys add to :class:`LLMTask`:
    - ``max_iterations`` (int): loop cap (default 8).
    - ``output_key`` (str): outputs key for the final answer (default
      ``"answer"``).

    Outputs: ``{output_key: <final text>, "tool_invocations": [...],
    "iterations": <n>}``.

    A processor stores the conversation after each answer of the model and after each tool call. When a
    worker is lost, the next run goes on from the last stored step, and only the call that was interrupted is
    made again. Nothing is stored outside a processor, with ``STABILIZE_ISOLATION_MODE=process`` or in an
    in-memory SQLite database.

    A transient error of the client is raised while no tool has been called. After a tool call it ends
    the task as TERMINAL.
    """

    aliases: ClassVar[list[str]] = ["agent", "react_agent", "agent_loop"]
    reset_context_keys: tuple[str, ...] = (AGENT_LOOP_KEY,)

    def __init__(
        self,
        client: LLMClient | None = None,
        tools: ToolRegistry | None = None,
        *,
        policy: WorkerPolicy | None = None,
    ) -> None:
        super().__init__(client, policy=policy)
        self._tools = tools

    def build_tools(self, stage: StageExecution) -> ToolRegistry:
        """Return the tool registry for this agent. Override or pass to ctor."""
        if self._tools is not None:
            return self._tools
        from stabilize.llm.tools import ToolRegistry

        return ToolRegistry()

    def execute(self, stage: StageExecution) -> TaskResult:
        try:
            client = self.build_client(stage)
            registry = self.build_tools(stage)
        except StoredKeyError as e:
            return TaskResult.terminal(error=str(e), context=without_key(stage.context))
        except Exception as e:
            return TaskResult.terminal(error=f"Agent setup failed: {e}")

        with open_loop(type(self).__name__) as loop:
            if loop.result is None:
                loop.result = self._run_loop(stage, client, registry, loop)
            return loop.result

    def _run_loop(self, stage: StageExecution, client: LLMClient, tools: ToolRegistry, loop: OpenLoop) -> TaskResult:
        try:
            talk = Conversation(self._messages(stage)) if loop.state is None else Conversation.restored(loop.state)
        except Exception as e:
            return TaskResult.terminal(error=f"Agent setup failed: {e}")
        schemas = tools.schemas() or None
        while True:
            try:
                result = self._step(stage, client, tools, schemas, talk)
            except Exception as e:
                if is_transient(e) and not talk.invocations:
                    raise
                return TaskResult.terminal(error=f"Agent loop failed: {e}")
            if result is not None:
                return result
            loop.save(talk.state())

    def _step(
        self,
        stage: StageExecution,
        client: LLMClient,
        tools: ToolRegistry,
        schemas: list[dict[str, Any]] | None,
        talk: Conversation,
    ) -> TaskResult | None:
        """Make the next tool call, or ask the model once; a result when the loop has ended."""
        if talk.waiting:
            call = talk.waiting[0]
            name = call.get("function", call).get("name", "")
            try:
                answer = tools.dispatch(call)
                text = answer if isinstance(answer, str) else _to_text(answer)
            except Exception as tool_error:
                text = f"ERROR: {tool_error}"
            talk.answered(call, name, text)
            return None

        max_iterations = int(stage.context.get("max_iterations", 8))
        output_key = stage.context.get("output_key", "answer")
        if talk.iterations >= max_iterations:
            return TaskResult.failed_continue(
                error=f"Agent did not converge within {max_iterations} iterations",
                outputs={output_key: "", "tool_invocations": talk.invocations, "iterations": talk.iterations},
            )
        talk.iterations += 1
        response = client.chat(talk.messages, tools=schemas, temperature=stage.context.get("temperature"))
        if not response.has_tool_calls:
            return TaskResult.success(
                outputs={
                    output_key: response.content,
                    "tool_invocations": talk.invocations,
                    "iterations": talk.iterations,
                }
            )
        talk.messages.append(ChatMessage(role="assistant", content=response.content, tool_calls=response.tool_calls))
        talk.waiting = list(response.tool_calls)
        return None


def _to_text(value: Any) -> str:
    import json

    try:
        return json.dumps(value, default=str)
    except Exception:
        return str(value)
