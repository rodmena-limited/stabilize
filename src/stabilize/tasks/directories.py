"""The working directory of a program that a task starts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.models.stage.planned_digests import own_value

if TYPE_CHECKING:
    from collections.abc import Mapping

    from stabilize.tasks.worker_policy import WorkerPolicy


def working_directory(context: Mapping[str, Any], policy: WorkerPolicy) -> str | None:
    """The ``cwd`` of the stage. One that only an earlier stage supplied has to lie in the file roots.

    Raises:
        NotAllowedError: An earlier stage names a directory that the worker does not allow
    """
    own = own_value(context, "cwd")
    if own:
        return str(own)
    supplied = context.get("cwd")
    return policy.allowed_file("cwd", str(supplied)) if supplied else None
