"""Chat client for any server that speaks the OpenAI chat-completions format.

Uses only the standard library (urllib), so the LLM toolkit adds no runtime dependency.
"""

from __future__ import annotations

import http.client
import json
import os
import ssl
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

from stabilize.errors.permanent import PermanentError
from stabilize.errors.transient import TransientError
from stabilize.redaction import redact_userinfo
from stabilize.tasks.http.guarded_opener import is_blocked_peer
from stabilize.tasks.stage_endpoint import NoRedirect

FORMAT = "openai"
DEFAULT_BASE_URL = "https://api.openai.com/v1"
_TRY_LATER = frozenset({408, 429})


def own_endpoint() -> str:
    """The model server of this process: ``OPENAI_BASE_URL``, or the default."""
    return os.getenv("OPENAI_BASE_URL") or DEFAULT_BASE_URL


@dataclass
class ChatMessage:
    """One chat message. ``tool_calls`` / ``tool_call_id`` support tool loops."""

    role: str
    content: str | None = None
    tool_calls: list[dict[str, Any]] | None = None
    tool_call_id: str | None = None
    name: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"role": self.role}
        if self.content is not None:
            out["content"] = self.content
        if self.tool_calls:
            out["tool_calls"] = self.tool_calls
        if self.tool_call_id:
            out["tool_call_id"] = self.tool_call_id
        if self.name:
            out["name"] = self.name
        return out


@dataclass
class ChatResponse:
    """A model response: assistant text and any requested tool calls."""

    content: str
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def has_tool_calls(self) -> bool:
        return bool(self.tool_calls)


class LLMClient:
    """Chat client for one model on one server (stdlib only).

    It sends ``POST {base_url}/chat/completions`` in the OpenAI format, which most model servers and
    gateways accept. Without a ``base_url`` it takes ``OPENAI_BASE_URL``, and without an ``api_key`` it takes
    ``OPENAI_API_KEY``. ``api`` names the format, and ``openai`` is the only one.
    """

    def __init__(
        self,
        model: str,
        base_url: str | None = None,
        api_key: str | None = None,
        api: str = FORMAT,
        timeout: float = 120.0,
        default_options: dict[str, Any] | None = None,
    ) -> None:
        if api != FORMAT:
            raise ValueError(
                f"'api' is {api!r}, and the client speaks the {FORMAT!r} format only. Leave 'api' out and set "
                "'base_url' to the address under which the server offers /chat/completions"
            )
        self.model = model
        self.api = api
        self.timeout = timeout
        self.default_options = default_options or {}
        self.base_url = (base_url or own_endpoint()).rstrip("/")
        self.api_key = api_key or os.getenv("OPENAI_API_KEY")
        self.opener: urllib.request.OpenerDirector | None = None

    def chat(
        self,
        messages: list[ChatMessage],
        tools: list[dict[str, Any]] | None = None,
        temperature: float | None = None,
        **options: Any,
    ) -> ChatResponse:
        """Send a chat request and return the assistant response.

        Args:
            messages: Conversation so far.
            tools: Optional tool/function schemas to expose.
            temperature: Sampling temperature (falls back to default_options).
            **options: Extra provider options merged into the request.
        """
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": [m.to_dict() for m in messages],
        }
        if tools:
            payload["tools"] = tools
        if temperature is not None:
            payload["temperature"] = temperature
        payload.update(self.default_options)
        payload.update(options)

        data = self._post(f"{self.base_url}/chat/completions", payload)
        choice = (data.get("choices") or [{}])[0]
        msg = choice.get("message", {})
        return ChatResponse(
            content=msg.get("content") or "",
            tool_calls=msg.get("tool_calls") or [],
            raw=data,
        )

    def _post(self, url: str, payload: dict[str, Any]) -> dict[str, Any]:
        body = json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        if self.api_key:
            request.add_unredirected_header("Authorization", f"Bearer {self.api_key}")
        opener = self.opener or urllib.request.build_opener(NoRedirect())
        try:
            with opener.open(request, timeout=self.timeout) as response:
                parsed: dict[str, Any] = json.loads(response.read().decode("utf-8"))
                return parsed
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", errors="replace")
            message = f"LLM request failed ({e.code}): {detail}"
            if 300 <= e.code < 400:
                target = redact_userinfo(e.headers.get("Location") or "another address")
                message = f"LLM request failed ({e.code}): the endpoint redirects to {target}, which is not followed"
            if e.code in _TRY_LATER or e.code >= 500:
                raise LLMUnavailableError(message, retry_after=_retry_after(e)) from e
            raise LLMRequestError(message) from e
        except urllib.error.URLError as e:
            message = f"LLM request failed: {e.reason}"
            if isinstance(e.reason, ssl.SSLCertVerificationError) or is_blocked_peer(e):
                raise LLMRequestError(message) from e
            raise LLMUnavailableError(message) from e
        except (OSError, http.client.HTTPException) as e:
            if is_blocked_peer(e):
                raise LLMRequestError(f"LLM request failed: {e}") from e
            raise LLMUnavailableError(f"LLM request failed: {type(e).__name__}: {e}") from e
        except ValueError as e:
            raise LLMRequestError(f"LLM answered with something other than JSON: {e}") from e


def _retry_after(answer: urllib.error.HTTPError) -> float | None:
    """The Retry-After header in seconds; None without one or when it holds a date."""
    value = (answer.headers.get("Retry-After") or "").strip()
    return float(value) if value.isascii() and value.isdigit() else None


class LLMError(Exception):
    """Raised when an LLM chat request fails."""


class LLMRequestError(PermanentError, LLMError):
    """The endpoint refused the request or its answer cannot be read. Another run would fail the same way."""


class LLMUnavailableError(TransientError, LLMError):
    """The endpoint gave no answer, or answered 408, 429 or 5xx. The engine runs the task again."""
