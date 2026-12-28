"""The line of workflows that wait for a slot of their pipeline config."""

from __future__ import annotations

import re
from typing import NamedTuple

_TABLE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class Waiting(NamedTuple):
    """One BUFFERED workflow. ``limit`` is None where the store does not report it without loading the workflow."""

    id: str
    limit: int | None
    is_canceled: bool
    expired: bool

    @property
    def leaves(self) -> bool:
        """Whether the workflow leaves the line without starting."""
        return self.is_canceled or self.expired

    def fits(self, running: int) -> bool:
        return self.limit is None or self.limit <= 0 or running < self.limit


def beside(own: str, name: str) -> str | None:
    """The queue table *name* in the schema of the table *own*; None when *name* is not a plain identifier."""
    if not _TABLE_NAME.fullmatch(name):
        return None
    schema = own.rpartition(".")[0]
    return f"{schema}.{name}" if schema else name
