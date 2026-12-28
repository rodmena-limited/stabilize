"""Builds the model client that the context of a stage describes."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any
from urllib.error import URLError

from stabilize.llm.client import LLMClient, LLMUnavailableError
from stabilize.models.stage.planned_digests import DECLARED_VALUES, guarded_context
from stabilize.tasks.secret_values import MASK
from stabilize.tasks.stage_endpoint import same_server, stage_opener
from stabilize.tasks.worker_policy import LLM_CONTEXT_KEY, NotAllowedError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from stabilize.tasks.worker_policy import WorkerPolicy

OLLAMA = "http://localhost:11434"
OLLAMA_CLOUD = "https://ollama.com"
OPENAI = "https://api.openai.com/v1"


class StoredKeyError(NotAllowedError):
    """The stage context holds an API key, and the worker does not take one from there."""

    def __init__(self) -> None:
        super().__init__(
            "'api_key' in the stage context is stored as plain text, and this worker does not use it. Give the key "
            f"to the client of the task or to the environment of the worker. The worker allows it in {LLM_CONTEXT_KEY}."
        )


def without_key(context: Mapping[str, Any]) -> dict[str, Any]:
    """The context changes that take ``api_key`` out of a stored stage."""
    changes: dict[str, Any] = {"api_key": MASK}
    declared = context.get(DECLARED_VALUES)
    if isinstance(declared, dict) and "api_key" in declared:
        changes[DECLARED_VALUES] = {**declared, "api_key": MASK}
    return changes


def client_of_stage(stage_context: Mapping[str, Any], policy: WorkerPolicy) -> LLMClient:
    """A client for ``model``, ``api``, ``base_url`` and ``api_key`` of the context.

    A ``base_url`` that is neither the worker's own endpoint nor allowed by its policy is refused. The key in
    the environment of the worker goes to the worker's own endpoint and to the provider that issued it.

    Raises:
        ValueError: No model, or a value that the worker refuses
        LLMUnavailableError: The host of the ``base_url`` cannot be resolved now
    """
    context = guarded_context(stage_context, "llm")
    model = context.get("model")
    if not model:
        raise ValueError("LLMTask needs a client or a 'model' in context")
    key = context.get("api_key")
    if key and not policy.llm_context_key:
        raise StoredKeyError
    base_url = context.get("base_url")
    client = LLMClient(model=model, base_url=base_url, api_key=key, api=context.get("api", "openai"))
    if not base_url or same_server(base_url, *_own_endpoints()):
        return client
    try:
        client.opener = stage_opener(policy, "base_url", base_url)
    except URLError as error:
        raise LLMUnavailableError(f"LLM request failed: {error.reason}") from error
    if not key:
        client.api_key = _key_issued_by(base_url)
    return client


def _own_endpoints() -> tuple[str, str]:
    return os.getenv("OLLAMA_HOST", OLLAMA), os.getenv("OPENAI_BASE_URL", OPENAI)


def _key_issued_by(url: str) -> str | None:
    if same_server(url, OLLAMA_CLOUD):
        return os.getenv("OLLAMA_API_KEY")
    return os.getenv("OPENAI_API_KEY") if same_server(url, OPENAI) else None
