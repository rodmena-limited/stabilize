"""Digests of the request keys a stage's context held when the stage was planned.

The planner fills a stage's context with its ancestors' outputs. HTTPTask leaves a value out of
its request when only an ancestor supplied it. A task may write the same key after planning, in
the stored context or in a copy it passes on. The digest recorded at planning tells the two
apart from the context alone.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import TYPE_CHECKING, Any

from stabilize.models.stage.engine_keys import HYDRATED_KEYS

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

logger = logging.getLogger(__name__)

PLANNED_DIGESTS = "_planned_digests"
DECLARED_VALUES = "_declared_values"
GUARDED_KEYS: dict[str, tuple[str, ...]] = {
    "shell": ("shell", "env"),
    "python": ("python_path", "env"),
    "http": ("allow_private_urls", "verify_ssl", "ca_cert", "client_cert", "client_key"),
    "docker": (
        "privileged",
        "allow_privileged",
        "cap_add",
        "allow_dangerous_capabilities",
        "security_opt",
        "network",
        "volumes",
        "gpus",
    ),
    "ssh": ("strict_host_key",),
    "llm": ("base_url", "api_key"),
    "highway": ("highway_api_endpoint", "highway_api_key"),
}
DIGESTED_KEYS = frozenset(
    {"url", "headers", "body", "host", "user", "cwd", "context", "dockerfile"},
).union(*GUARDED_KEYS.values())


def _normalised(value: Any) -> Any:
    if isinstance(value, bool) or not isinstance(value, (int, float, list, dict)):
        return value
    if isinstance(value, list):
        return [_normalised(item) for item in value]
    if isinstance(value, dict):
        return {key: _normalised(item) for key, item in value.items()}
    number = float(value)
    return int(number) if number.is_integer() and abs(number) < 2**53 else number


def digest(value: Any) -> str:
    """SHA-256 of the value as the stores write it and read it back.

    The stores serialise a context with ``json.dumps(..., default=str)``. PostgreSQL returns a
    number in its own notation, so 1.0 and 1 and 1e2 and 100 are digested alike.
    """
    try:
        text = json.dumps(_normalised(json.loads(json.dumps(value, default=str))), sort_keys=True)
    except (TypeError, ValueError, OverflowError, RecursionError):
        text = repr(value)
    return hashlib.sha256(text.encode("utf-8", "backslashreplace")).hexdigest()


def planned_digests(context: Mapping[str, Any], ancestor_keys: Iterable[str]) -> dict[str, str]:
    return {key: digest(context[key]) for key in sorted(DIGESTED_KEYS.intersection(ancestor_keys)) if key in context}


def changed_since_planning(context: Mapping[str, Any], key: str) -> bool:
    digests = context.get(PLANNED_DIGESTS)
    if not isinstance(digests, dict) or key not in digests:
        return False
    return bool(digest(context.get(key)) != digests[key])


def declared_or_current(context: Mapping[str, Any], key: str) -> Any:
    digests = context.get(PLANNED_DIGESTS)
    declared = context.get(DECLARED_VALUES)
    if not isinstance(digests, dict) or key not in digests:
        return context.get(key)
    if not isinstance(declared, dict) or key not in declared:
        return context.get(key)
    if digest(context.get(key)) != digests[key]:
        return context.get(key)
    return declared[key]


def own_value(context: Mapping[str, Any], key: str) -> Any:
    """The stage's own value for a key, or None when only an ancestor supplied one.

    The planner records the value a stage declared for a key an ancestor also outputs. That value
    is returned even after a later plan put the ancestor's output in the context. A value written
    after planning, in the stored context or in a copy a task passes on, differs from the digest
    the planner recorded and is returned. A context planned by 0.35.0 carries no digest and is read
    by the first two rules. A context planned before 0.35.0 carries no record, and its value is
    returned as it stands.
    """
    declared = context.get(DECLARED_VALUES)
    if isinstance(declared, dict):
        if changed_since_planning(context, key):
            return context.get(key)
        if key in declared:
            return declared[key]
        if key in (context.get(HYDRATED_KEYS) or ()):
            return None
    return context.get(key)


def guarded_context(context: Mapping[str, Any], task: str) -> dict[str, Any]:
    """A copy of the context in which each guarded key of *task* holds the stage's own value.

    A guarded key that only an ancestor supplied is left out, and the log names it.
    """
    view = dict(context)
    left_out = []
    for key in GUARDED_KEYS[task]:
        if key not in view:
            continue
        value = own_value(context, key)
        if value is None and view[key] is not None:
            left_out.append(key)
            del view[key]
        else:
            view[key] = value
    if left_out:
        logger.warning(
            "The %s task does not use %s, which only an earlier stage supplied. The stage has to declare it.",
            task,
            ", ".join(left_out),
        )
    return view
