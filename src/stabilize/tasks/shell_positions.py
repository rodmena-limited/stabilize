"""What a value has to be at a place where bash evaluates the word around it."""

from __future__ import annotations

import re

NUMERIC = re.compile(r"[+-]?[0-9][0-9A-Za-z_.]*\Z")
_INERT = re.compile(r"[^$`]*\Z")
_ASSOCIATIVE = re.compile(r"\b(?:declare|typeset|local|readonly|export)\s+-[A-Za-z]*A")
_PARAMETER_SUBSCRIPT = re.compile(r"\$\{[!#]?\w+\[[^\]]*\Z")
_PARAMETER_OFFSET = re.compile(r"\$\{(?:\w+|[@*])(?:\[[^\]]*\])?:(?![-=+?])")
_SUBSCRIPT_START = re.compile(r"(?:^|[\s;&|(])\w*\[[^\]]*\Z")
_SUBSCRIPT_END = re.compile(r"[^\]]*\]+\+?=")
_COMMAND_START = (
    r"(?:^|[;&|({\n!`]|\b(?:do|then|else|if|elif|while|until|time|builtin|command)\b)[ \t]*(?:\w+=\S*[ \t]+)*"
)
_LET = re.compile(_COMMAND_START + r"let[ \t][^;&|\n]*\Z")
_DECLARATION = re.compile(
    _COMMAND_START + r"(?P<word>declare|typeset|local|readonly|export)(?P<arguments>[ \t][^;&|\n]*)\Z"
)
_OPTIONS = re.compile(r"(?:^|\s)[\"']?-([A-Za-z]+)")
_VARIABLE_NAME = re.compile(r"(?:[A-Za-z_]\w*(?:\[[0-9]+\])?)?\Z")
_NO_SUBSTITUTION = re.compile(r"(?:(?!\$[({\[]|`|[<>]\()[\s\S])*\Z")
_COMPARED_BEFORE = re.compile(r"\s-(?:eq|ne|lt|le|gt|ge)\s+\S*\Z")
_COMPARED_AFTER = re.compile(r"\S*\s+-(?:eq|ne|lt|le|gt|ge)\s")
_NAMED_VARIABLE = re.compile(r"\s-v\s+\S*\Z")
UNFIT = {
    NUMERIC: "is not a number",
    _INERT: "holds a $ or a backquote",
    _VARIABLE_NAME: "is not the name of a variable",
    _NO_SUBSTITUTION: "holds a command substitution",
}


def _declared_as(declaration: re.Match[str]) -> re.Pattern[str] | None:
    """What an argument of ``declare`` and its relatives has to match under the options before it."""
    options = "".join(_OPTIONS.findall(declaration.group("arguments")))
    if "i" in options:
        return NUMERIC
    if "n" in options and declaration.group("word") not in ("export", "readonly"):
        return _VARIABLE_NAME
    return _NO_SUBSTITUTION if "a" in options or "A" in options else None


def in_parameter(text: str, before: str) -> re.Pattern[str] | None:
    """The form of a value inside ``${...}``. *before* starts with the ``${``, and *text* is the whole command."""
    if _PARAMETER_SUBSCRIPT.match(before):
        return _INERT if _ASSOCIATIVE.search(text) else NUMERIC
    return NUMERIC if _PARAMETER_OFFSET.match(before) else None


def in_command(text: str, before: str, after: str, value: str) -> re.Pattern[str] | None:
    """The form of *value* between *before* and *after*, or None where the shell does not evaluate it."""
    if _SUBSCRIPT_START.search(before) and _SUBSCRIPT_END.match(after):
        return _INERT if _ASSOCIATIVE.search(text) else NUMERIC
    if _LET.search(before):
        return NUMERIC
    declared = _DECLARATION.search(before)
    if declared is not None:
        return _declared_as(declared)
    _, opened, test = before.rpartition("[[")
    if not opened or "]]" in test:
        return None
    if _COMPARED_BEFORE.search(test) or _COMPARED_AFTER.match(after):
        return NUMERIC if value.strip() else None
    return _INERT if _NAMED_VARIABLE.search(test) else None
