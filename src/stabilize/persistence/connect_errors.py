"""Why a pool could not open a connection, for the caller whose wait for one timed out."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from stabilize.redaction import redact_against

if TYPE_CHECKING:
    from collections.abc import Iterator

ATTRIBUTE = "stabilize_connect_errors"
CONNECT_ARGUMENT = "stabilize_connect_errors"
POOLER_HINT = (
    "The server or a pooler in front of it refused a startup parameter. With PgBouncer add options to "
    "ignore_startup_parameters, and set what the engine asked for (search_path, lock_timeout) for the "
    "role with ALTER ROLE ... SET."
)


class ConnectErrors:
    """The error of the last attempt of one pool to connect, or None once an attempt succeeded."""

    def __init__(self, connection_string: str) -> None:
        self._connection_string = connection_string
        self.last: str | None = None

    @contextmanager
    def watching(self) -> Iterator[None]:
        try:
            yield
        except Exception as error:
            self.last = redact_against(str(error), self._connection_string).strip()
            raise
        self.last = None

    def explain(self, text: str) -> str:
        if self.last is None:
            return text
        hint = f". {POOLER_HINT}" if "startup parameter" in self.last else ""
        return f"{text}; the last attempt to connect failed: {self.last}{hint}"


def explained(pool: Any, text: str) -> str:
    """*text*, with the reason of the pool's last failed attempt to connect when there is one."""
    errors = getattr(pool, ATTRIBUTE, None)
    return errors.explain(text) if isinstance(errors, ConnectErrors) else text
