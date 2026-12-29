"""Masks the values that a stage names under ``secrets`` in what a task logs, stores and reports."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, TypeVar
from urllib.parse import quote, quote_plus

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from stabilize.tasks.result import TaskResult

Text = TypeVar("Text", str, bytes)

MASK = "***"


def secret_values(names: Iterable[str], *sources: Mapping[str, Any]) -> list[str]:
    """The texts to mask for *names*, looked up in each of *sources*, longest first.

    A list or a dictionary counts as a whole and with each text in it. A text also counts as Python and JSON
    write it between quotes.
    """
    found: set[str] = set()
    for name in names:
        for source in sources:
            value = source.get(name)
            for text in (*_texts_in(value), *([] if value is None else [str(value)])):
                found.update((text, text.strip(), repr(text)[1:-1], json.dumps(text)[1:-1]))
    found.discard("")
    return sorted(found, key=len, reverse=True)


def _texts_in(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [text for item in value.values() for text in _texts_in(item)]
    if isinstance(value, (list, tuple)):
        return [text for item in value for text in _texts_in(item)]
    return []


def url_forms(values: list[str]) -> list[str]:
    """*values* and the forms they take in a URL, longest first."""
    forms = {form for value in values for form in (value, quote(value), quote(value, safe=""), quote_plus(value))}
    return sorted(forms, key=len, reverse=True)


def masked(text: Text, values: Iterable[str]) -> Text:
    """*text* with each of *values* replaced by ``***``."""
    for value in values:
        if isinstance(text, bytes):
            text = text.replace(value.encode("utf-8", "surrogateescape"), MASK.encode())
        else:
            text = text.replace(value, MASK)
    return text


def without_secrets(result: TaskResult, context: Mapping[str, Any]) -> TaskResult:
    """*result* with the values that ``secrets`` in *context* names masked in its error text."""
    names = context.get("secrets")
    if not isinstance(names, (list, tuple)) or not names:
        return result
    env = context.get("env")
    values = url_forms(secret_values(map(str, names), context, env if isinstance(env, dict) else {}))
    for part in (result.context, result.outputs):
        if isinstance(part.get("error"), str):
            part["error"] = masked(part["error"], values)
    return result


def masked_within(value: Any, values: list[str]) -> Any:
    """*value* with :func:`masked` applied to each text in it, dictionary keys included."""
    if not values:
        return value
    if isinstance(value, str):
        return masked(value, values)
    if isinstance(value, dict):
        return {masked_within(key, values): masked_within(item, values) for key, item in value.items()}
    if isinstance(value, list):
        return [masked_within(item, values) for item in value]
    return value
