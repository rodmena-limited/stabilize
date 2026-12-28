"""Builds the model client that the context of a stage describes."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from urllib.error import URLError

from stabilize.llm.client import FORMAT, LLMClient, LLMUnavailableError, own_endpoint
from stabilize.models.stage.planned_digests import DECLARED_VALUES, guarded_context
from stabilize.tasks.secret_values import MASK
from stabilize.tasks.stage_endpoint import same_server, stage_opener
from stabilize.tasks.worker_policy import LLM_CONTEXT_KEY, NotAllowedError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from stabilize.tasks.worker_policy import WorkerPolicy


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
    the environment of the worker goes to the worker's own endpoint only.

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
    client = LLMClient(model=model, base_url=base_url, api_key=key, api=context.get("api", FORMAT))
    if not base_url or same_server(base_url, own_endpoint()):
        return client
    try:
        client.opener = stage_opener(policy, "base_url", base_url)
    except URLError as error:
        raise LLMUnavailableError(f"LLM request failed: {error.reason}") from error
    client.api_key = key
    return client
