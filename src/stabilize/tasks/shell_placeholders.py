r"""Places context values into a shell command as literal text.

``fill`` reads the command once, from left to right, and keeps the quoting state
the shell has at each position: unquoted text, single and double quotes,
``$'...'``, command substitution, arithmetic, parameter expansion, comments and
here-documents. The value is quoted for that state. The inserted text is not
searched for placeholders. ``${name}`` belongs to the shell and stays as it is,
and so does ``\{name}`` in unquoted text.

``PlaceholderError`` is raised for a value that has no literal form at its position,
and for a value with characters special to a shell where the state is not known.
A word that bash evaluates as arithmetic takes a number only: text in ``((...))``, ``$((...))``
and ``$[...]``, an operand of ``-eq`` or ``-lt`` in ``[[ ]]``, an argument of ``let``
and ``declare -i``, the offset in ``${name:offset}`` and the subscript of an array. A subscript takes any text without
``$`` and backquotes when the command declares an associative array. An argument of ``declare -n`` takes the name
of a variable, and one of ``declare -a`` any text without a substitution.

Bash also evaluates a variable that got its value elsewhere in the command. A command that evaluates one in
any place therefore refuses a value with a substitution behind a ``[``, wherever its placeholder stands.
"""

from __future__ import annotations

import re
import shlex
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

_PLAIN = "plain"
_SINGLE = "single"
_ANSI = "ansi"
_DOUBLE = "double"
_HEREDOC = "heredoc"
_BACKQUOTE = "backquote"
_SUBSTITUTION = "substitution"
_GROUP = "group"
_ARITHMETIC = "arithmetic"
_BRACKET = "bracket"
_PARAMETER = "parameter"

_QUOTES = (_SINGLE, _ANSI, _DOUBLE)
_WORD_BREAKS = " \t\n;&|()`"
_ORDINARY = re.compile(r"[A-Za-z0-9_@%+=:,./-]*\Z")
_NUMERIC = re.compile(r"[+-]?[0-9][0-9A-Za-z_.]*\Z")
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
_NAMED_ARGUMENT = r"\b[^;&|\n]*?[ \t][\"']?[^=\s;&|]*[${]"
_EVALUATES = re.compile(
    r"\(\(|\$\[|\[\[|\w\[[^\]]*\]\+?="
    r"|\$\{(?:!|[#!]?\w+\[|\w+:(?![-=+?])|\w+@P)"
    r"|\blet\b|\bprintf[ \t]+-v|\bwait\b[^;&|\n]*-p|(?:\btest|\[)[ \t][^;&|\n]*-v[ \t]"
    r"|\b(?:declare|typeset|local|export|readonly)\b[^;&|\n]*[ \t][\"']?-\w*[aAin]"
    r"|\b(?:integer|nameref|RANDOM=|SRANDOM=|OPTIND=|HISTCMD=|SECONDS=|LINENO=|PS4=)"
    r"|\b(?:declare|typeset|local|export|readonly|unset|read|mapfile|readarray|getopts)" + _NAMED_ARGUMENT
)
_EXPANDS_AGAIN = re.compile(r"\$\{\w+(?:\[[^\]]*\])?@P|\bPS4=")
_DECLARES_ARRAY = re.compile(r"\b(?:declare|typeset|local|export|readonly)\b[^;&|\n]*[ \t][\"']?-\w*[aA]")
_INNER_SUBSCRIPT = re.compile(r"\w\[")
_SUBSTITUTES = r"(?:\$[({]|`|[<>]\()"
_IN_SUBSCRIPT = re.compile(r"\[[\s\S]*" + _SUBSTITUTES)
_IN_ARRAY = re.compile(r"\s*\([\s\S]*" + _SUBSTITUTES)
_ANY_SUBSTITUTION = re.compile(_SUBSTITUTES)
_COMPARED_BEFORE = re.compile(r"\s-(?:eq|ne|lt|le|gt|ge)\s+\S*\Z")
_COMPARED_AFTER = re.compile(r"\S*\s+-(?:eq|ne|lt|le|gt|ge)\s")
_NAMED_VARIABLE = re.compile(r"\s-v\s+\S*\Z")
_HEREDOC_OPERATOR = re.compile(
    r"<<(?P<tabs>-?)[ \t]*"
    r"(?:'(?P<single>[^'\n]*)'|\"(?P<double>[^\"\n]*)\"|\\(?P<escaped>[^\s;&|<>()'\"\\`$]+)"
    r"|(?P<bare>[^\s;&|<>()'\"\\`$]+))(?=[\s;&|<>()]|\Z)"
)


class PlaceholderError(ValueError):
    """The value has no literal form at the place of its placeholder."""


def fill(command: str, values: Mapping[str, str]) -> str:
    """Replace each ``{key}`` of *command* by the value of *key*, quoted for the place where it stands."""
    present = {key: value for key, value in values.items() if "{" + key + "}" in command}
    if not present:
        return command
    filler = _Filler(command, present)
    filled = filler.fill()
    used = [(match.group(1), present[match.group(1)]) for match in filler.placeholder.finditer(command)]
    _refuse_hidden_command(command, filler.active_text(), used)
    return filled


def _refuse_hidden_command(command: str, active: str, used: list[tuple[str, str]]) -> None:
    """Refuse a value that bash would run a part of, if *active* evaluates a variable that holds it."""
    if not _EVALUATES.search(active):
        return
    text = "".join(value for _, value in used)
    if (
        _IN_SUBSCRIPT.search(text)
        or ((_EXPANDS_AGAIN.search(active) or _INNER_SUBSCRIPT.search(command)) and _ANY_SUBSTITUTION.search(text))
        or (_DECLARES_ARRAY.search(command) and any(_IN_ARRAY.match(value) for _, value in used))
    ):
        keys = ", ".join(sorted({key for key, value in used if _ANY_SUBSTITUTION.search(value) or "[" in value}))
        raise PlaceholderError(
            f"the value of {keys} holds a command substitution, and the command has shell arithmetic, an array, "
            "a name reference or a word such as 'read' that evaluates what a variable holds; pass the value in 'env'"
        )


_UNFIT = {
    _NUMERIC: "is not a number",
    _INERT: "holds a $ or a backquote",
    _VARIABLE_NAME: "is not the name of a variable",
    _NO_SUBSTITUTION: "holds a command substitution",
}


def _declared_as(declaration: re.Match[str]) -> re.Pattern[str] | None:
    """What an argument of ``declare`` and its relatives has to match under the options before it."""
    options = "".join(_OPTIONS.findall(declaration.group("arguments")))
    if "i" in options:
        return _NUMERIC
    if "n" in options and declaration.group("word") not in ("export", "readonly"):
        return _VARIABLE_NAME
    return _NO_SUBSTITUTION if "a" in options or "A" in options else None


class _Filler:
    def __init__(self, text: str, values: Mapping[str, str], base: str = _PLAIN) -> None:
        self.text = text
        self.values = values
        self.placeholder = re.compile(r"\{(" + "|".join(re.escape(key) for key in values) + r")\}")
        self.stack = [base]
        self.opened = [0]
        self.pending: list[tuple[str, bool, bool]] = []
        self.out: list[str] = []
        self.pos = 0
        self.unknown = False
        self.literals: list[tuple[int, int]] = []

    def active_text(self) -> str:
        """The command without the single-quoted texts of several words, which the shell never evaluates."""
        if self.unknown:
            return self.text
        kept, start = [], 0
        for first, last in self.literals:
            if any(char.isspace() for char in self.text[first:last]):
                kept.append(self.text[start:first])
                start = last
        return "".join([*kept, self.text[start:]])

    def fill(self) -> str:
        while self.pos < len(self.text):
            match = self.placeholder.match(self.text, self.pos)
            if match is not None:
                self.out.append(self._literal(match.group(1), match.end()))
                self.pos = match.end()
            else:
                self._step()
        return "".join(self.out)

    def _take(self, count: int) -> None:
        self.out.append(self.text[self.pos : self.pos + count])
        self.pos += count

    def _enter(self, kind: str, count: int) -> None:
        self.stack.append(kind)
        self.opened.append(self.pos)
        self._take(count)

    def _leave(self, count: int) -> None:
        self.stack.pop()
        self.opened.pop()
        self._take(count)

    def _enclosing(self, depth: int | None = None, through: str = _PARAMETER) -> str:
        """The innermost state below *depth* that is not *through*."""
        for kind in reversed(self.stack[:depth]):
            if kind != through:
                return kind
        return _PLAIN

    def _step(self) -> None:
        kind = self.stack[-1]
        char = self.text[self.pos]
        if kind in (_SINGLE, _ANSI) and char == "'":
            if kind == _SINGLE:
                self.literals.append((self.opened[-1], self.pos + 1))
            self._leave(1)
        elif kind == _SINGLE:
            self._take(1)
        elif kind == _ANSI:
            self._take(2 if char == "\\" else 1)
        elif self._enclosing() in (_DOUBLE, _HEREDOC):
            self._step_in_double(kind, char)
        else:
            self._step_in_plain(kind, char)

    def _step_in_double(self, kind: str, char: str) -> None:
        if char == "\\":
            escapable = "$`\\\n" if self._enclosing() == _HEREDOC else '$`\\\n"'
            following = self.text[self.pos + 1 : self.pos + 2]
            if following and following in escapable:
                self._take(2)
            elif self.placeholder.match(self.text, self.pos + 1):
                self.out.append("\\\\")
                self.pos += 1
            else:
                self._take(1)
        elif char == '"' and kind == _DOUBLE:
            self._leave(1)
        elif char == '"' and kind == _PARAMETER:
            self._enter(_DOUBLE, 1)
        elif char == "}" and kind == _PARAMETER:
            self._leave(1)
        elif not self._expansion(char):
            self._take(1)

    def _step_in_plain(self, kind: str, char: str) -> None:
        two = self.text[self.pos : self.pos + 2]
        shell_syntax = kind not in (_ARITHMETIC, _BRACKET, _PARAMETER)
        if char == "\\":
            self.unknown = self.unknown or _BACKQUOTE in self.stack
            self._take(2)
        elif char == "'":
            self._enter(_SINGLE, 1)
        elif char == '"' or two == '$"':
            self._enter(_DOUBLE, 1 if char == '"' else 2)
        elif two == "$'":
            self._enter(_ANSI, 2)
        elif self._expansion(char):
            return
        elif char == "}" and kind == _PARAMETER:
            self._leave(1)
        elif kind == _BRACKET and char in "[]":
            self._enter(_BRACKET, 1) if char == "[" else self._leave(1)
        elif two == "((" and (self._at_word_start() or self.text[self.pos - 1].isalpha()):
            self._enter(_ARITHMETIC, 2)
        elif two == "))" and kind == _ARITHMETIC:
            self._leave(2)
        elif char == "(":
            self._enter(_GROUP, 1)
        elif char == ")":
            self._close_group(kind)
        elif char == "#" and shell_syntax and self._at_word_start():
            self._comment()
        elif two == "<<" and shell_syntax:
            self._heredoc_operator()
        elif char == "\n" and self.pending:
            self._take(1)
            self._heredoc_bodies()
        else:
            if len(self.stack) > 1 and self._at_word_start() and self.text.startswith("case", self.pos):
                self.unknown = True
            self._take(1)

    def _at_word_start(self) -> bool:
        return self.pos == 0 or self.text[self.pos - 1] in _WORD_BREAKS

    def _expansion(self, char: str) -> bool:
        """Enter or leave a substitution that starts or ends here; False when there is none."""
        if char == "`":
            if _BACKQUOTE in self.stack:
                opened = len(self.stack) - 1 - self.stack[::-1].index(_BACKQUOTE)
                self.unknown = self.unknown or opened != len(self.stack) - 1
                del self.stack[opened:], self.opened[opened:]
                self._take(1)
            else:
                self._enter(_BACKQUOTE, 1)
            return True
        for token, kind in (
            ("$((", _ARITHMETIC),
            ("$(", _SUBSTITUTION),
            ("${", _PARAMETER),
            ("$[", _BRACKET),
        ):
            if self.text.startswith(token, self.pos):
                self._enter(kind, len(token))
                return True
        return False

    def _close_group(self, kind: str) -> None:
        if kind in (_GROUP, _SUBSTITUTION):
            self._leave(1)
            return
        if kind == _ARITHMETIC:
            self.stack[-1] = _SUBSTITUTION
        self.unknown = self.unknown or len(self.stack) > 1
        self._take(1)

    def _comment(self) -> None:
        end = self.text.find("\n", self.pos)
        end = len(self.text) if end < 0 else end
        self.unknown = self.unknown or _BACKQUOTE in self.stack
        self.out.append(
            self.placeholder.sub(lambda m: self.values[m.group(1)].replace("\n", " "), self.text[self.pos : end])
        )
        self.pos = end

    def _heredoc_operator(self) -> None:
        if self.text.startswith("<<<", self.pos):
            self._take(3)
            return
        match = _HEREDOC_OPERATOR.match(self.text, self.pos)
        if match is None or self.placeholder.search(match.group()) or _BACKQUOTE in self.stack:
            self.unknown = True
            self._take(2)
            return
        name = next(match.group(g) for g in ("single", "double", "escaped", "bare") if match.group(g) is not None)
        self.pending.append((name, bool(match.group("tabs")), match.group("bare") is not None))
        self._take(len(match.group()))

    def _heredoc_bodies(self) -> None:
        for name, strips_tabs, expands in self.pending:
            start = end = self.pos
            while end < len(self.text) and not self._ends_heredoc(self._line_at(end), name, strips_tabs):
                end += len(self._line_at(end)) + 1
            end = min(end, len(self.text))
            body = self.text[start:end]
            if expands:
                filled = _Filler(body, self.values, _HEREDOC).fill()
            else:
                filled = self.placeholder.sub(lambda m: self.values[m.group(1)], body)
            if any(self._ends_heredoc(line, name, strips_tabs) for line in filled.split("\n")):
                raise PlaceholderError(f"a placeholder value holds the line {name!r}, which ends the here-document")
            self.out.append(filled)
            self.pos = end
            self._take(len(self._line_at(end)) + 1)
        self.pending = []

    def _line_at(self, start: int) -> str:
        end = self.text.find("\n", start)
        return self.text[start:] if end < 0 else self.text[start:end]

    @staticmethod
    def _ends_heredoc(line: str, name: str, strips_tabs: bool) -> bool:
        return (line.lstrip("\t") if strips_tabs else line) == name

    def _in_arithmetic(self) -> bool:
        for kind in reversed(self.stack):
            if kind in (_ARITHMETIC, _BRACKET):
                return True
            if kind not in (_GROUP, _PARAMETER, *_QUOTES):
                break
        return False

    def _evaluated_word(self, value: str, end: int) -> re.Pattern[str] | None:
        """What a value has to match where bash evaluates the word around it, or None where it does not."""
        quoted = self.stack[-1] in _QUOTES
        depth = len(self.stack) - (2 if quoted else 1)
        while depth and self.stack[depth] == _GROUP:
            depth -= 1
        before = self.text[self.opened[depth] : self.opened[-1] if quoted else self.pos]
        after = self.text[end:]
        subscript = _INERT if _ASSOCIATIVE.search(self.text) else _NUMERIC
        if self.stack[depth] == _PARAMETER:
            if _PARAMETER_SUBSCRIPT.match(before):
                return subscript
            return _NUMERIC if _PARAMETER_OFFSET.match(before) else None
        if self.stack[depth] == _HEREDOC:
            return None
        if _SUBSCRIPT_START.search(before) and _SUBSCRIPT_END.match(after):
            return subscript
        if _LET.search(before):
            return _NUMERIC
        declared = _DECLARATION.search(before)
        if declared is not None:
            return _declared_as(declared)
        _, opened, test = before.rpartition("[[")
        if not opened or "]]" in test:
            return None
        if _COMPARED_BEFORE.search(test) or _COMPARED_AFTER.match(after):
            return _NUMERIC if value.strip() else None
        return _INERT if _NAMED_VARIABLE.search(test) else None

    def _literal(self, key: str, end: int) -> str:
        """The value of *key* in the form the shell reads back as that value in the present state."""
        value = self.values[key]
        kind = self.stack[-1]
        quoted = self._enclosing() if kind == _PARAMETER else kind
        evaluated = _NUMERIC if self._in_arithmetic() else self._evaluated_word(value, end)
        if evaluated is not None and not evaluated.match(value):
            raise PlaceholderError(f"the value of {{{key}}} {_UNFIT[evaluated]}, and the shell evaluates it there")
        if (self.unknown or (kind == _PARAMETER and quoted != _PLAIN)) and not _ORDINARY.match(value):
            raise PlaceholderError(
                f"the value of {{{key}}} holds characters that are special to a shell, "
                "and the quoting at its placeholder cannot be determined"
            )
        if quoted == _SINGLE:
            text = value.replace("'", "'\\''")
        elif quoted == _ANSI:
            text = "'" + shlex.quote(value) + "$'"
        elif quoted == _DOUBLE:
            text = re.sub(r'([\\$`"])', r"\\\1", value)
        elif quoted == _HEREDOC:
            text = re.sub(r"([\\$`])", r"\\\1", value)
        else:
            text = shlex.quote(value)
        for depth in range(len(self.stack) - 1, -1, -1):
            if self.stack[depth] == _BACKQUOTE:
                special = r'([\\$`"])' if self._enclosing(depth) == _DOUBLE else r"([\\$`])"
                text = re.sub(special, r"\\\1", text)
        return text
