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

from stabilize.tasks.shell_edits import changes_text
from stabilize.tasks.shell_escapes import (
    can_end_command,
    can_hide_command,
    can_open_subscript,
    readings,
)
from stabilize.tasks.shell_reach import Dangers, Evaluated
from stabilize.tasks.shell_variables import (
    BUILTINS,
    COMPUTED,
    DERIVED,
    DOCUMENT,
    DYNAMIC,
    END,
    LITERAL,
    MASKED,
    NAME,
    NAMING,
    OUTPUT,
    PARENTHESIS,
    PROMPTS,
    RUNNERS,
    SCOPE,
    TEST,
    VALUE,
    VARIABLE,
)

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    from stabilize.tasks.shell_words import Reading

_START = r"(?:^|[\s;&|(){}!])"
_END = r"(?=[\s;&|)<>]|\Z)"
_REST = r"[^;&|\n]*"
_INTEGERS = "BASHPID|RANDOM|SRANDOM|SECONDS|LINENO|HISTCMD|OPTIND|COLUMNS|LINES|SHLVL|HISTSIZE"

_INDEXED = rf"\w+[\[{TEST}](?!(?:[0-9]+|[@*])[\]{MASKED}](?:[\s;&|)]|\+?=(?!=)|\Z))"
_ALWAYS = re.compile(
    rf"{_START}(?:let|integer|nameref|float){_END}"
    rf"|{_START}\[\[(?=\s)(?:(?!\]\])[\s\S])*?\s-(?:eq|ne|lt|le|gt|ge|v)(?=\s)"
    r"|\{\w+\["
    rf"|(?<![\w{DYNAMIC}])(?:{_INTEGERS}){_END[:-1]}|\+?=)"
    rf"|{_START}(?:declare|typeset|local|export|readonly)\b{_REST}\s-\w*[aAinEF]"
    rf"|{_START}(?:{NAMING})(?=\s){_REST}?\s[^=\s;&|]*{DYNAMIC}"
    rf"|{_START}(?:{NAMING})(?=\s){_REST}?\s{_INDEXED}"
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
    rf"{_START}(?:compgen|complete){_END}|\[[^\n]*\]\+?=|(?i:prompt_?subst)",
    re.MULTILINE,
)
_FILLS_PROMPT = re.compile(
    rf"(?<![\w{DYNAMIC}])(?:{'|'.join(PROMPTS)})\+?=(?![\w.,:/@%+{MASKED}{TEST}-]*(?:[\s;&|)]|\Z))"
)
_DECLARING_NAMES = ("declare", "typeset", "local", "export", "readonly")
_DECLARES = re.compile(rf"{_START}(?:{'|'.join(_DECLARING_NAMES)})(?=\s){_REST}", re.MULTILINE)
_DECLARES_COMPUTED = re.compile(rf"{_DECLARES.pattern}?\s[^\s=;&|]*{COMPUTED}", re.MULTILINE)
_ASSIGNS = re.compile(r"[ \t]\w+(?:\[[^\]]*\])?\+?=")
_LISTING_NAMES = ("compgen", "complete")
_LISTS_WORDS = re.compile(rf"[ \t]-\w*(?:[WC]|{_UNKNOWN})|[ \t]+{COMPUTED}(?=[ \t]|\Z)")
_ARRAY = re.compile(
    r"\s-\w*[aA]|\w\+?=\(|\b(?:mapfile|readarray)\b|\w\["
    r"|\b(?:PIPESTATUS|DIRSTACK|GROUPS|FUNCNAME|COMPREPLY|COMP_WORDS|MAPFILE|COPROC|BASH_(?!ENV=)\w+)="
)

_PARAMETER = re.compile(
    r"\$\{(?:[!(]"
    r"|#?(?:\w+|[@*])\[(?!(?:[@*]|[0-9]+)\])"
    r"|(?:\w+|[@*])(?:\[[^\]]*\])?:(?![-=+?])(?!\s*\(?-?[0-9]+\)?(?::\s*\(?-?[0-9]+\)?)?\})"
    r"|#?(?:\w+|[@*#?$!-])(?:\[[^\]]*\])?@P)"
)
_PROMPT_PARAMETER = re.compile(r"\$\{(?:\(|!?(?:\w+|[@*#?$!-])(?:\[[^\]]*\])?@P)")

_SUBSTITUTION = re.compile(r"\$[({\[]|`|[<>]\(")
_BEGINS_BEFORE_VALUE = re.compile(r"(?:\\\$|\$\$|\$['\"]+)['\"]*\{|[<>]['\"]+\{")
_QUOTING = re.compile(r"\\+\n?|['\"]")
_LAST_WORDS = re.compile(r"(?<!\w)(?:_(?!\w)|BASH)")
_WRITTEN_BRACKET = re.compile(rf"(?i:x5b|u0*5b)|\\0?133|\\(?:x|[uU]0*|[0-7]{{0,2}})[{DYNAMIC}{COMPUTED}]")
_BEGINS_ESCAPE = re.compile(r"\\(?:x[0-9A-Fa-f]?|[0-7]{1,3}|[uU][0-9A-Fa-f]{0,7})['\"]*\{")
_COMPLETES = re.compile(r"[xuU]?[0-9A-Fa-f]{0,8}[({]")
_JSON_OBJECT = re.compile(r"\{\"\w+\"\s*:")
_HALF_ESCAPE = re.compile(r"\\[xuU]?[0-9A-Fa-f]{0,7}\Z")
_MAKES_DOLLAR = re.compile(rf"\\[0-7xuU\\]|\$\(|`|{_START}(?:read|vared|source|sysread|getopts|\.)(?=\s)", re.MULTILINE)
_CHANGES_TEXT = re.compile(
    rf"\$\((?!\()|`|\$\{{[^}}]*[/#%:^,@(]|(?<!\w)IFS=|{_START}(?:read|vared|source|sysread|getopts|eval|\.)(?=\s)",
    re.MULTILINE,
)
_INSERTS_DOLLAR = re.compile(r"/[^\s/}]*(?:\\[$`]|\$(?=[}/]))|(?<![\w-])(?:tr|sed|awk|perl)\s[^;&|\n]*[$`]")
_CONTINUES_ESCAPE = re.compile(r"[0-9A-Fa-f]{1,7}")
_PROMPT_NAME = re.compile(rf"(?<!\w)(?:{'|'.join(PROMPTS)})(?!\w)")
_SETS_PROMPT = re.compile(rf"(?<!\w)(?:{'|'.join(PROMPTS)})\+?=")
_ENVIRONMENT = re.compile(
    rf"{_START}env\s+(?P<words>(?:[^\s;&|]*[-={VALUE}{OUTPUT}{COMPUTED}{NAME}][^\s;&|]*\s+)+)", re.MULTILINE
)
_SHOWS_PROMPT = re.compile(
    rf"xtrace|SHELLOPTS|{_START}set\s{_REST}-\w*x|{_START}(?:\S*/)?(?:\w*sh|busybox){_END}", re.MULTILINE
)
_MARKS = re.compile(rf"[{LITERAL}{SCOPE}{DERIVED}{DOCUMENT}][0-9]+{END}|{END}")
_EXPANSIONS = re.compile(rf"{VARIABLE.pattern}|[{VALUE}{OUTPUT}][0-9]+{END}|{COMPUTED}")
_CALCULATES = re.compile(
    rf"{_START}(?:let|integer|float|nameref){_END}|{_START}(?:declare|typeset|local|export|readonly)\b{_REST}\s-\w*[iEFn]"
    rf"|(?<![\w{DYNAMIC}])(?:{_INTEGERS})(?:\[[^\]]*\])?\+?=",
    re.MULTILINE,
)
_COMPARED = re.compile(r"(?P<left>[^\s()]+)\s+-(?:eq|ne|lt|le|gt|ge)\s+(?P<right>[^\s()]+)")
_TESTED_NAME = re.compile(r"\s-[vR]\s+(?P<name>[^\s()]+)")
_GIVEN = re.compile(rf"(?P<name>(?<=\s)(?:{END}*\w[\w{END}]*[\[{TEST}]\S*[\]{MASKED}]{END}*(?=\+?=)|[^\s=]*?))\+?=\S*")
_DECLARES_LIST = re.compile(rf"{_START}(?:declare|typeset|local|export|readonly)\b{_REST}\s-\w*[aA]", re.MULTILINE)
_RUNS_CODE = re.compile(
    rf"{_START}(?:{'|'.join(RUNNERS)}|(?:[^\s;&|]*/)?(?:\w*sh|busybox)[-.\d]*){_END}"
    rf"|(?:^|[;&|({{!)]|\b(?:then|do|else)\b)\s*\.(?=\s)",
    re.MULTILINE,
)
_RUNS_FILE = re.compile(
    rf"{_START}(?:[^\s;&|]*/)?(?:\w*sh[-.\d]*(?:\s+-(?!\w*[csoO])\w+)*|flock(?:\s+-(?!\w*c)\w+(?:\s+[0-9.]+)?)*)"
    r"\s+(?!/dev/|/proc/)(?:[\w.-]*/)*(?P<stem>\w[\w-]*)[\w.-]*(?=\s|\Z)"
)
_LATER_CODE = re.compile(r"'[^']*\$[^']*'|\\\$|\$'|<<-?\s*['\"\\]")
_WRITES_SOMEWHERE = re.compile(r"(?:>|\b(?:tee|cp|mv|dd|ln|install)\s)[^;&|\n]*[$*?]")
_ARITHMETIC = re.compile(r"\(\(")
_OLD_ARITHMETIC = re.compile(r"\$\[")
_SETS_ELEMENT = re.compile(
    rf"{_START}(?:{NAMING})(?=\s){_REST}?\s{_INDEXED}|(?<!\w){_INDEXED}(?:[^\n]*[\]{MASKED}]\+?=|[^\n;&|]*\s\+?=(?=[^\s=]))",
    re.MULTILINE,
)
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


def _evaluates_words(text: str, spellings: str, values: Sequence[str]) -> bool:
    """Whether a command evaluates a variable by the words that it has.

    *text* has a mark for each variable, and *spellings* the texts that the variables can hold.
    """
    if _COMPUTED_OPTION.search(spellings) or _ALIAS.search(text) or _ALIAS.search(spellings):
        return True
    if any(_may_be(word, _EVALUATING_NAMES) for word, _ in _computed_commands(spellings)):
        return True
    text = f"{text}\n{spellings}".replace(COMPUTED, DYNAMIC)
    return bool(
        _RUNS_TEXT.search(text)
        or _FILLS_PROMPT.search(spellings)
        or _ALWAYS.search(text)
        or (_VARIABLE_OPTION.search(text) and _gives_option(values, "-v"))
        or (_WAIT_OPTION.search(text) and _gives_option(values, r"-\w*p"))
    )


def _evaluated_parts(raw: str, both: str) -> list[Evaluated]:
    """The words that the evaluating command *raw* evaluates. *both* holds its spellings."""
    if _CALCULATES.search(both) or any(_may_be(word, _EVALUATING_NAMES) for word, _ in _computed_commands(both)):
        return [Evaluated(raw, True, apart=True)]
    if "[[" in both and not _DECLARES.search(both):
        parts = [
            Evaluated(match[side], True, apart=True) for match in _COMPARED.finditer(raw) for side in ("left", "right")
        ]
        parts += [Evaluated(match["name"], False, apart=True) for match in _TESTED_NAME.finditer(raw)]
        return parts or [Evaluated(raw, True, apart=True)]
    return [Evaluated(raw if _DECLARES_LIST.search(both) else _GIVEN.sub(r"\g<name>", raw), False, apart=True)]


def _evaluated_words(reading: Reading, values: Sequence[str]) -> list[Evaluated]:
    """The words of the command that the shell evaluates, apart from its arithmetic."""
    found: list[Evaluated] = []
    for raw, spelled in reading.commands.items():
        text = _REDIRECTION.sub(" ", _EXPANSIONS.sub(DYNAMIC, _MARKS.sub("", raw)))
        spellings = _REDIRECTION.sub(" ", "\n".join(dict.fromkeys(spelled)))
        if _evaluates_words(text, spellings, values):
            found += _evaluated_parts(_REDIRECTION.sub(" ", raw), f"{text}\n{spellings}")
    return found


def _runs_other_code(command: str, spelled: Sequence[str]) -> bool:
    """Whether the program that *spelled* starts runs only a file, whose text *command* does not write."""
    scripts = [_RUNS_FILE.search(text) for text in spelled]
    if not scripts or any(
        script is None or _RUNS_CODE.search(f" {text[script.end() :]}")
        for script, text in zip(scripts, spelled, strict=True)
    ):
        return False
    if _LATER_CODE.search(command) is None:
        return True
    names = {script["stem"] for script in scripts if script}
    mentioned = any(len(re.findall(rf"\b{re.escape(name)}\b", command)) != 1 for name in names)
    return not mentioned and _WRITES_SOMEWHERE.search(command) is None


def _code_words(command: str, reading: Reading) -> list[Evaluated]:
    """The commands that hand code to a shell, and that code."""
    runners = [
        raw
        for raw, spelled in reading.commands.items()
        if _RUNS_CODE.search("\n".join([raw, *spelled])) and not _runs_other_code(command, spelled)
    ]
    return [*(Evaluated(raw, True) for raw in runners), *(Evaluated(text, True) for text in reading.quoted_code)]


def _writes_bracket(command: str, written: str, reading: Reading, env: Mapping[str, str]) -> bool:
    """Whether the command, or a variable that it reads from *env*, holds a ``[`` that can start a subscript.

    *written* holds the command as it is and its spellings.
    """
    if reading.brackets or _WRITTEN_BRACKET.search(written) or ("[" in command and _LAST_WORDS.search(written)):
        return True
    return any("[" in str(env.get(name, "")) for name in _REFERENCE.findall(command))


def _is_risky(value: str, command: str) -> bool:
    """Whether *value* holds a substitution, alone or with the text in front of its placeholder."""
    forms = readings(value)
    if any(_SUBSTITUTION.search(form) or form.endswith(("$", "<", ">")) for form in forms):
        return True
    if _BEGINS_BEFORE_VALUE.search(command) and any(form.startswith(("(", "{", "[")) for form in forms):
        return True
    if _HALF_ESCAPE.search(value) and _is_completing(value):
        return True
    return _BEGINS_ESCAPE.search(command) is not None and _CONTINUES_ESCAPE.match(value) is not None


def _is_completing(value: str, *, alone: bool = False) -> bool:
    """Whether *value* becomes a substitution behind a ``$``, or behind the first digits of an escape.

    A JSON object does not, because ``${"`` is an error and ``${name:`` only names a variable. It counts unless it is
    *alone*, because the variable can hold another value.
    """
    if alone and _JSON_OBJECT.match(value):
        return False
    return any(_COMPLETES.match(form) for form in readings(value))


def _makes_dollar(command: str, values: Sequence[str], env: Mapping[str, str]) -> bool:
    """Whether the command can get a ``$`` from an escape, from another program or from one of its variables."""
    if _MAKES_DOLLAR.search(command) or any(_HALF_ESCAPE.search(value) for value in values):
        return True
    return any(char in str(env.get(name, "")) for name in _REFERENCE.findall(command) for char in "$\\")


def _expanded_words(command: str, reading: Reading, both: str, *, runs_code: bool, prompts: bool) -> list[Evaluated]:
    """The words that a shell expands as a whole: prompts, the files that it loads first, and lists of an array.

    *both* holds the command without its quotes and its spellings.
    """
    named = PROMPTS if _SHOWS_PROMPT.search(both) else sorted(set(_PROMPT_NAME.findall(both)))
    found = [Evaluated(name, True) for name in named]
    lists = PARENTHESIS in both and _ARRAY.search(both) is not None
    for raw, spelled in reading.commands.items():
        text = "\n".join([_EXPANSIONS.sub(DYNAMIC, _MARKS.sub("", raw)), *spelled])
        fills = _RUNS_TEXT.search(text) or _FILLS_PROMPT.search("\n".join(spelled))
        if fills or (lists and _DECLARES.search(text)) or _DECLARES_COMPUTED.search(text):
            found.append(Evaluated(raw, False))
        elif _SETS_PROMPT.search(text) and _SETS_PROMPT.search(raw) is None:
            found += [Evaluated(word, False) for word in raw.split() if "=" in word]
        for match in _ENVIRONMENT.finditer(raw):
            found += [
                Evaluated(word, False) for word in match["words"].split() if _EXPANSIONS.search(word.partition("=")[0])
            ]
    if prompts:
        found += reading.evaluated
        found += _code_words(command, reading) if runs_code else []
    return found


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
    risky = any(_is_risky(value, command) for value in values)
    alone = len(set(values)) == 1
    completing = any(_is_completing(value, alone=alone) for value in values)
    likely = risky or (completing and _LATER_CODE.search(command) is not None)
    changeable = any(can_hide_command(value, changed=True) for value in values)
    ending = any(can_end_command(value) for value in values)
    if not (risky or completing or changeable or ending):
        return False
    if everywhere or unknown:
        if (ending and _INSERTS_DOLLAR.search(command)) or (completing and _makes_dollar(command, values, env)):
            return True
        return likely or (changeable and _CHANGES_TEXT.search(command) is not None)
    bare = _QUOTING.sub("", "\n".join([command, *reading.single_quoted])).replace("`", ";")
    text = _REDIRECTION.sub(" ", reading.text())
    spellings = _REDIRECTION.sub(" ", reading.variants(env))
    runs_code = _RUNS_CODE.search(f"{text}\n{spellings}") is not None
    code, fills = "", _FILLS_PROMPT.search(spellings) is not None
    if runs_code:
        shown, inner = reading.code()
        fills = fills or _FILLS_PROMPT.search(inner) is not None
        fills = fills or len(_FILLS_PROMPT.findall(shown)) > len(_FILLS_PROMPT.findall(text))
        code = "\n".join([shown, inner, *(_QUOTING.sub("", one) for one in reading.single_quoted)])
        text, spellings = f"{text}\n{shown}", f"{spellings}\n{inner}"
    opens_list = PARENTHESIS in text + spellings or any(value.lstrip().startswith("(") for value in values)
    both = f"{text}\n{spellings}"
    changed = changeable and changes_text(command, both)
    changeable = changeable and any(can_hide_command(value, changed=changed) for value in values)
    opens_list = opens_list and (likely or changeable)
    if opens_list and _DECLARES.search(both) and _ARRAY.search(both):
        return True
    if opens_list and _DECLARES_COMPUTED.search(spellings):
        return True
    for word, rest in _computed_commands(spellings) if likely or changeable else ():
        if opens_list and _may_be(word, _DECLARING_NAMES) and _ASSIGNS.search(rest):
            return True
        if _may_be(word, _LISTING_NAMES) and _LISTS_WORDS.search(rest):
            return True
    prompts = bool(
        reading.prompts or fills or _RUNS_TEXT.search(both) or (runs_code and _PROMPT_PARAMETER.search(bare))
    )
    if likely and prompts:
        return True
    dangers = Dangers(
        [_is_risky(value, command) or can_hide_command(value, changed=changed) for value in reading.given],
        [_is_completing(value, alone=alone) for value in reading.given],
        [can_end_command(value) for value in reading.given],
        any(can_open_subscript(value) for value in values),
    )
    expanded = _expanded_words(command, reading, both, runs_code=runs_code, prompts=prompts)
    if reading.expands_value(expanded, dangers):
        return True
    calculates = runs_code and bool(
        _ARITHMETIC.search(code)
        or _OLD_ARITHMETIC.search(bare)
        or _PARAMETER.search(bare)
        or _SETS_ELEMENT.search(f"{bare}\n{both}")
    )
    by_words = _evaluates_words(text, spellings, values)
    if not (calculates or by_words or reading.evaluates or reading.prompts):
        return False
    if risky and any("[" in form for value in values for form in readings(value)):
        return True
    bracket = _writes_bracket(command, f"{command}\n{bare}\n{both}", reading, env)
    if risky and bracket:
        return True
    evaluated = _evaluated_words(reading, values)
    if runs_code and (calculates or by_words):
        evaluated += _code_words(command, reading)
    if (risky or changeable) and by_words and not evaluated and not runs_code:
        return True
    return reading.holds_value(evaluated, dangers, bracket=bracket)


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
        found = {key for key, value in used if _SUBSTITUTION.search(value) or "[" in value} or {key for key, _ in used}
        reason = "and the command has shell arithmetic, an array, a name reference or a word such as 'read' that "
        if unknown:
            reason = "and the task could not determine the quotes of the command, where a shell "
        elif everywhere:
            reason = "and a value with one is passed on only to sh, bash and dash, because this shell "
        raise PlaceholderError(
            f"the value of {', '.join(sorted(found))} can hold a command substitution, {reason}"
            "evaluates what a variable holds; pass the value in 'env'"
        )
