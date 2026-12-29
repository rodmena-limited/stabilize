import json
import os

from stabilize import (
    Orchestrator,
    Queue,
    QueueProcessor,
    StageExecution,
    Task,
    TaskRegistry,
    TaskResult,
    WorkflowStore,
)
from stabilize.events import (
    SqliteEventStore,
    configure_event_sourcing,
)
from stabilize.llm import ChatMessage, LLMClient, LLMRequestError

MODEL = os.getenv("LLM_EXAMPLE_MODEL", "gpt-4o-mini")


class GenerateTask(Task):
    """
    Generate text with the model server that OPENAI_BASE_URL names.

    Context Parameters:
        prompt: The prompt to send to the model (required)
        system: System prompt to set context (optional)
        temperature: Sampling temperature (default: 0.7)
        max_tokens: Maximum tokens to generate (optional)
        format: Response format - "json" for JSON mode (optional)

    Outputs:
        response: Generated text response
        model: Model used
        total_tokens: Number of tokens in the prompt and in the answer
        json: The parsed response with format="json", or None
    """

    def execute(self, stage: StageExecution) -> TaskResult:
        prompt = stage.context.get("prompt")
        if not prompt:
            return TaskResult.terminal(error="No 'prompt' specified in context")

        messages = [ChatMessage("user", prompt)]
        if stage.context.get("system"):
            messages.insert(0, ChatMessage("system", stage.context["system"]))
        options = {}
        if stage.context.get("max_tokens"):
            options["max_tokens"] = stage.context["max_tokens"]
        if stage.context.get("format") == "json":
            options["response_format"] = {"type": "json_object"}

        print(f"  [GenerateTask] Generating with {MODEL}...")
        try:
            answer = LLMClient(MODEL).chat(messages, temperature=stage.context.get("temperature", 0.7), **options)
        except LLMRequestError as error:
            return TaskResult.terminal(error=str(error))

        outputs = {
            "response": answer.content,
            "model": MODEL,
            "total_tokens": answer.raw.get("usage", {}).get("total_tokens", 0),
        }
        if stage.context.get("format") == "json":
            try:
                outputs["json"] = json.loads(answer.content)
            except json.JSONDecodeError:
                outputs["json"] = None
        return TaskResult.success(outputs=outputs)


def setup_pipeline_runner(store: WorkflowStore, queue: Queue) -> tuple[QueueProcessor, Orchestrator]:
    """Create processor and orchestrator with GenerateTask registered."""
    task_registry = TaskRegistry()
    task_registry.register("generate", GenerateTask)

    # Enable event sourcing — all handler events are recorded automatically
    event_store = SqliteEventStore("sqlite:///:memory:", create_tables=True)
    configure_event_sourcing(event_store)

    processor = QueueProcessor(queue, store=store, task_registry=task_registry)

    orchestrator = Orchestrator(queue, store=store)
    return processor, orchestrator
