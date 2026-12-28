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

from stabilize.tasks.shell_variables import BUILTINS, COMPUTED, DYNAMIC, NAMING, PARENTHESIS, RUNNERS

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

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
_UNKNOWN = f"[{DYNAMIC}{COMPUTED}]"
_COMMAND_WORD = re.compile(
    rf"(?:^|[;&|({{!)]|\b(?:if|elif|while|until|then|do|else|time|coproc|command|builtin|jobs)\b(?:\s+-\w+)*)\s*"
    rf"(?:\w+\+?=\S*\s+)*(?P<word>[^\s;&|=()<>]*{_UNKNOWN}[^\s;&|=()<>]*)",
    re.MULTILINE,
)
_EVALUATING_NAMES = (*BUILTINS.split("|"), "[", "alias", "builtin", "command", "eval", "source", "trap", ".")
_COMPUTED_OPTION = re.compile(
    rf"{_START}printf\s+(?:--\s+)?{COMPUTED}(?=[\s\w{DYNAMIC}{COMPUTED}]|\Z)"
    rf"|{_START}(?:test|\[|wait)\s(?:{_REST}\s)?{COMPUTED}\s+[^\s;&|]*{_UNKNOWN}",
    re.MULTILINE,
)
_ALIAS = re.compile(rf"{_START}alias\s|\bBASH_ALIASES\b")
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
_DECLARING_NAMES = ("declare", "typeset", "local", "export", "readonly")
_DECLARES = re.compile(rf"{_START}(?:{'|'.join(_DECLARING_NAMES)})(?=\s){_REST}", re.MULTILINE)
_DECLARES_COMPUTED = re.compile(rf"{_DECLARES.pattern}?\s[^\s=;&|]*{COMPUTED}", re.MULTILINE)
_ASSIGNS = re.compile(r"[ \t]\w+(?:\[[^\]]*\])?\+?=")
_LISTING_NAMES = ("compgen", "complete")
_LISTS_WORDS = re.compile(rf"[ \t]-\w*(?:[WC]|{_UNKNOWN})|[ \t]+{COMPUTED}(?=[ \t]|\Z)")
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
_BEGINS_BEFORE_VALUE = re.compile(r"\$['\"]*\{|[<>]['\"]+\{")
_QUOTING = re.compile(r"\\+\n?|['\"]")
_LAST_WORDS = re.compile(r"\$\{?[!#]?(?:_(?!\w)|BASH)")
_WRITTEN_BRACKET = re.compile(r"(?i:x5b|u0*5b)|\\0?133")
_RUNS_CODE = re.compile(
    rf"{_START}(?:{'|'.join(RUNNERS)}|(?:[^\s;&|]*/)?(?:\w*sh|busybox)[-.\d]*){_END}"
    rf"|(?:^|[;&|({{!)]|\b(?:then|do|else)\b)\s*\.(?=\s)",
    re.MULTILINE,
)
_ARITHMETIC = re.compile(r"\(\(|\$\[")
_REFERENCE = re.compile(r"\$\{?[!#]?([A-Za-z_]\w*)")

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


def _may_be(word: str, names: Sequence[str]) -> bool:
    """Whether *word*, in which some parts are not known, can be one of *names*."""
    known = ".*".join(re.escape(part) for part in re.split(f"{_UNKNOWN}+", word))
    return any(re.fullmatch(known, name) for name in names)


def _computed_commands(spellings: str) -> Iterator[tuple[str, str]]:
    """The command words that are not known in full, each with the rest of its line."""
    for match in _COMMAND_WORD.finditer(spellings):
        yield match["word"], spellings[match.end() :].partition("\n")[0]


def _evaluates(reading: Reading, text: str, spellings: str, values: Sequence[str]) -> bool:
    """Whether the command evaluates a variable.

    *text* has a mark for each variable, and *spellings* the texts that the variables can hold.
    """
    if _COMPUTED_OPTION.search(spellings) or _ALIAS.search(text) or _ALIAS.search(spellings):
        return True
    if any(_may_be(word, _EVALUATING_NAMES) for word, _ in _computed_commands(spellings)):
        return True
    text = f"{text}\n{spellings}".replace(COMPUTED, DYNAMIC)
    return bool(
        reading.evaluates
        or reading.prompts
        or _RUNS_TEXT.search(text)
        or _ALWAYS.search(text)
        or (_VARIABLE_OPTION.search(text) and _gives_option(values, "-v"))
        or (_WAIT_OPTION.search(text) and _gives_option(values, r"-\w*p"))
    )


def _writes_bracket(command: str, reading: Reading, env: Mapping[str, str]) -> bool:
    """Whether the command, or a variable that it reads from *env*, holds a ``[`` that can start a subscript."""
    if reading.brackets or _WRITTEN_BRACKET.search(command) or ("[" in command and _LAST_WORDS.search(command)):
        return True
    return any("[" in str(env.get(name, "")) for name in _REFERENCE.findall(command))


def _substitutes(values: Sequence[str], command: str) -> bool:
    """Whether a value holds a substitution, alone or with the text in front of its placeholder."""
    if any(_SUBSTITUTION.search(value) for value in values):
        return True
    begins = _BEGINS_BEFORE_VALUE.search(command) or any(value.endswith(("$", "<", ">")) for value in values)
    return bool(begins) and any(value.startswith(("(", "{", "[")) for value in values)


def _hides_command(
    command: str,
    reading: Reading,
    values: Sequence[str],
    env: Mapping[str, str],
    *,
    everywhere: bool,
    unknown: bool,
) -> bool:
    command = command.replace("\\\n", "")
    if not _substitutes(values, command):
        return False
    bare = _QUOTING.sub("", command).replace("`", ";")
    if unknown and (_PROMPT_PARAMETER.search(bare) or _RUNS_TEXT.search(bare)):
        return True
    text = _REDIRECTION.sub(" ", reading.text())
    spellings = _REDIRECTION.sub(" ", reading.variants(env))
    runs_code = _RUNS_CODE.search(f"{text}\n{spellings}") is not None
    if runs_code:
        shown, inner = reading.code()
        text, spellings = f"{text}\n{shown}", f"{spellings}\n{inner}"
    opens_list = PARENTHESIS in text + spellings or any(value.lstrip().startswith("(") for value in values)
    both = f"{text}\n{spellings}"
    if opens_list and _DECLARES.search(both) and (everywhere or _ARRAY.search(both)):
        return True
    if opens_list and _DECLARES_COMPUTED.search(spellings):
        return True
    for word, rest in _computed_commands(spellings):
        if opens_list and _may_be(word, _DECLARING_NAMES) and _ASSIGNS.search(rest):
            return True
        if _may_be(word, _LISTING_NAMES) and _LISTS_WORDS.search(rest):
            return True
    calculates = runs_code and (_ARITHMETIC.search(bare) or _PARAMETER.search(bare))
    if not (everywhere or calculates or _evaluates(reading, text, spellings, values)):
        return False
    if reading.prompts or (runs_code and _PROMPT_PARAMETER.search(bare)) or _RUNS_TEXT.search(both):
        return True
    if any("[" in value for value in values):
        return True
    return "[" in command if unknown else _writes_bracket(command, reading, env)


def refuse_hidden_command(
    command: str,
    reading: Reading,
    used: list[tuple[str, str]],
    env: Mapping[str, str],
    *,
    everywhere: bool,
    unknown: bool,
) -> None:
    """Refuse the values in *used* when the shell would run a part of one of them.

    *env* holds the variables that the stage gives to the command. *unknown* says that the quoting could not be
    determined at some place, and then the words are also looked at without any quotes.

    Raises:
        PlaceholderError: The command evaluates what its variables hold, and the values can hold a command
    """
    values = [value for _, value in used]
    if _hides_command(command, reading, values, env, everywhere=everywhere, unknown=unknown):
        keys = ", ".join(sorted({key for key, value in used if _SUBSTITUTION.search(value) or "[" in value}))
        raise PlaceholderError(
            f"the value of {keys} holds a command substitution, and the command has shell arithmetic, an array, "
            "a name reference or a word such as 'read' that evaluates what a variable holds; pass the value in 'env'"
        )
