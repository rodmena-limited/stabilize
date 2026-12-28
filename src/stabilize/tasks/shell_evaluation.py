"""Finds out whether a shell evaluates what the variables of a command hold.

Quoting keeps a value in one piece where its placeholder stands. Bash can still run a command inside the value
later on: it expands the subscript in ``a[$(cmd)]`` when it takes the text for arithmetic or for the name of a
variable. ``refuse_hidden_command`` raises ``PlaceholderError`` when the command evaluates variables and the
values can hold such a text.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING

from stabilize.tasks.shell_words import BUILTINS, COMPUTED, DYNAMIC, NAMING, PARENTHESIS

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from stabilize.tasks.shell_words import Reading

_START = r"(?:^|[\s;&|(){}!])"
_END = r"(?=[\s;&|)<>]|\Z)"
_REST = r"[^;&|\n]*"
_INTEGERS = "RANDOM|SRANDOM|SECONDS|LINENO|HISTCMD|OPTIND|COLUMNS|LINES|SHLVL|HISTSIZE"

_ALWAYS = re.compile(
    rf"{_START}(?:let|integer|nameref|float){_END}"
    rf"|{_START}\[\[(?=\s)(?:(?!\]\])[\s\S])*?\s-(?:eq|ne|lt|le|gt|ge|v)(?=\s)"
    r"|\{\w+\["
    rf"|(?<![\w{DYNAMIC}])(?:{_INTEGERS}){_END[:-1]}|\+?=)"
    rf"|{_START}(?:declare|typeset|local|export|readonly)\b{_REST}\s-\w*[aAinEF]"
    rf"|{_START}(?:{NAMING})(?=\s){_REST}?\s[^=\s;&|]*{DYNAMIC}"
    rf"|{_START}printf\s+(?:--\s+)?-(?:v|{DYNAMIC})"
    rf"|{_START}(?:test|\[)\s(?:{_REST}\s)?-(?:v{_END}|{DYNAMIC})"
    rf"|{_START}wait\s(?:{_REST}\s)?-(?:\w*p|\w*{DYNAMIC})",
    re.MULTILINE,
)
_BUILTIN_WORD = re.compile(rf"(?:^|[\s=;&|(<])(?:{BUILTINS}|\[){_END}", re.MULTILINE)
_COMPUTED_COMMAND = re.compile(
    rf"(?:^|[;&|({{!]|\b(?:then|do|else|command|builtin)\s)\s*(?:\w+=\S*[ \t]+)*[^\s;&|=]*{COMPUTED}", re.MULTILINE
)
_ALIAS = re.compile(rf"{_START}alias\s")
_REDIRECTION = re.compile(r"[0-9]*(?:<<<|<<-?|<>|>>|>\||[<>])&?[ \t]*[^\s;&|]+")
_VARIABLE_OPTION = re.compile(
    rf"{_START}printf\s+(?:--\s+)?{DYNAMIC}|{_START}(?:test|\[)\s{_REST}{DYNAMIC}", re.MULTILINE
)
_WAIT_OPTION = re.compile(rf"{_START}wait\s{_REST}{DYNAMIC}", re.MULTILINE)
_RUNS_TEXT = re.compile(
    rf"(?<![\w{DYNAMIC}])(?:PS[0-4]|BASH_ENV|ENV)\+?=|{_START}(?:compgen|complete){_END}|\[[^\n]*\]\+?="
    r"|(?i:prompt_?subst)",
    re.MULTILINE,
)
_DECLARES = re.compile(rf"{_START}(?:declare|typeset|local|export|readonly)(?=\s){_REST}", re.MULTILINE)
_ARRAY = re.compile(
    r"\s-\w*[aA]|\w\+?=\(|\b(?:mapfile|readarray)\b|\w\["
    r"|\b(?:PIPESTATUS|DIRSTACK|GROUPS|FUNCNAME|COMPREPLY|COMP_WORDS|MAPFILE|COPROC|BASH_\w+)="
)

_PARAMETER = re.compile(
    r"\$\{(?:[!(]"
    r"|#?(?:\w+|[@*])\[(?!(?:[@*]|[0-9]+)\])"
    r"|(?:\w+|[@*])(?:\[[^\]]*\])?:(?![-=+?])(?!\s*\(?-?[0-9]+\)?(?::\s*\(?-?[0-9]+\)?)?\})"
    r"|#?(?:\w+|[@*#?$!-])(?:\[[^\]]*\])?@P)"
)
_PROMPT_PARAMETER = re.compile(r"\$\{(?:\(|!?(?:\w+|[@*#?$!-])(?:\[[^\]]*\])?@P)")

_SUBSTITUTION = re.compile(r"\$[({\[]|`|[<>]\(")
_IN_SUBSCRIPT = re.compile(r"\[[\s\S]*(?:\$[({]|`|[<>]\()")
_INNER_SUBSCRIPT = re.compile(r"\w\[")

_BASH_LIKE = re.compile(r"(?:r?bash|sh|dash|ash|busybox|toybox)[-.\d]*")
_QUOTES_ALIKE = re.compile(r"(?:zsh|ksh|m?ksh\d*|pdksh|oksh|yash|posh|hush)[-.\d]*")


class PlaceholderError(ValueError):
    """The value has no literal form at the place of its placeholder."""


def shell_name(shell: bool | str) -> str:
    """The name of the program that ``shell`` starts, with every symbolic link followed."""
    return Path(shell if isinstance(shell, str) else "/bin/sh").resolve().name


def evaluates_everywhere(shell: str) -> bool:
    """Whether *shell* is one whose evaluating words are not listed here."""
    return _BASH_LIKE.fullmatch(shell) is None


def quotes_like_sh(shell: str) -> bool:
    return bool(_BASH_LIKE.fullmatch(shell) or _QUOTES_ALIKE.fullmatch(shell))


def parameter_flags(text: str) -> tuple[bool, bool]:
    """Whether the ``${...}`` that *text* begins with evaluates what a variable holds, and whether as a prompt."""
    return _PARAMETER.match(text) is not None, _PROMPT_PARAMETER.match(text) is not None


def _gives_option(values: Sequence[str], option: str) -> bool:
    """Whether the values can put *option*, such as ``-v``, in front of a word."""
    if any(re.search(rf"(?:^|\s){option}", value) for value in values):
        return True
    return any(value.endswith("-") for value in values) and any(value.startswith(option[-1]) for value in values)


def _evaluates(reading: Reading, text: str, values: Sequence[str]) -> bool:
    if _BUILTIN_WORD.search(text) and (_COMPUTED_COMMAND.search(text) or _ALIAS.search(text)):
        return True
    text = text.replace(COMPUTED, DYNAMIC)
    return bool(
        reading.evaluates
        or reading.prompts
        or _RUNS_TEXT.search(text)
        or _ALWAYS.search(text)
        or (_VARIABLE_OPTION.search(text) and _gives_option(values, "-v"))
        or (_WAIT_OPTION.search(text) and _gives_option(values, r"-\w*p"))
    )


def _substitutes(values: Sequence[str]) -> bool:
    """Whether one of the values, or two of them side by side, hold a substitution."""
    if any(_SUBSTITUTION.search(value) for value in values):
        return True
    return any(value.endswith(("$", "<", ">")) for value in values) and any(
        value.startswith(("(", "{", "[")) for value in values
    )


def _hides_command(
    command: str, reading: Reading, values: Sequence[str], env: Mapping[str, str], *, everywhere: bool
) -> bool:
    if not _substitutes(values):
        return False
    text = _REDIRECTION.sub(" ", f"{reading.text()}\n{reading.variants(env)}")
    opens_list = PARENTHESIS in text or any(value.lstrip().startswith("(") for value in values)
    if opens_list and _DECLARES.search(text) and (everywhere or _ARRAY.search(text)):
        return True
    if not (everywhere or _evaluates(reading, text, values)):
        return False
    if reading.prompts or _RUNS_TEXT.search(text) or _INNER_SUBSCRIPT.search(command):
        return True
    if len(values) == 1:
        return _IN_SUBSCRIPT.search(values[0]) is not None
    return any("[" in value for value in values)


def refuse_hidden_command(
    command: str, reading: Reading, used: list[tuple[str, str]], env: Mapping[str, str], *, everywhere: bool
) -> None:
    """Refuse the values in *used* when the shell would run a part of one of them.

    *env* holds the variables that the stage gives to the command.

    Raises:
        PlaceholderError: The command evaluates what its variables hold, and the values can hold a command
    """
    if _hides_command(command, reading, [value for _, value in used], env, everywhere=everywhere):
        keys = ", ".join(sorted({key for key, value in used if _SUBSTITUTION.search(value) or "[" in value}))
        raise PlaceholderError(
            f"the value of {keys} holds a command substitution, and the command has shell arithmetic, an array, "
            "a name reference or a word such as 'read' that evaluates what a variable holds; pass the value in 'env'"
        )
