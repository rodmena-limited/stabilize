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

Bash also evaluates a variable that got its value elsewhere in the command. ``shell_evaluation`` finds the
commands that do, and they refuse a value that can hold a command, wherever its placeholder stands.
"""

from __future__ import annotations

import re
import shlex
from typing import TYPE_CHECKING

from stabilize.tasks.shell_evaluation import (
    PlaceholderError,
    evaluates_everywhere,
    parameter_flags,
    quotes_like_sh,
    refuse_hidden_command,
)
from stabilize.tasks.shell_words import Reading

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
_COMPARED_BEFORE = re.compile(r"\s-(?:eq|ne|lt|le|gt|ge)\s+\S*\Z")
_COMPARED_AFTER = re.compile(r"\S*\s+-(?:eq|ne|lt|le|gt|ge)\s")
_NAMED_VARIABLE = re.compile(r"\s-v\s+\S*\Z")
_HEREDOC_OPERATOR = re.compile(
    r"<<(?P<tabs>-?)[ \t]*"
    r"(?:'(?P<single>[^'\n]*)'|\"(?P<double>[^\"\n]*)\"|\\(?P<escaped>[^\s;&|<>()'\"\\`$]+)"
    r"|(?P<bare>[^\s;&|<>()'\"\\`$]+))(?=[\s;&|<>()]|\Z)"
)


def fill(command: str, values: Mapping[str, str], shell: str = "bash", env: Mapping[str, str] | None = None) -> str:
    """Replace each ``{key}`` of *command* by the value of *key*, quoted for the place where it stands.

    *shell* is the name of the program that will read the command, and *env* the variables that the stage sets.
    """
    present = {key: value for key, value in values.items() if "{" + key + "}" in command}
    if not present:
        return command
    filler = _Filler(command, present)
    filled = filler.fill()
    used = [(match.group(1), present[match.group(1)]) for match in filler.placeholder.finditer(command)]
    if not quotes_like_sh(shell):
        for key, value in used:
            if not _ORDINARY.match(value):
                raise PlaceholderError(
                    f"the value of {{{key}}} holds characters that are special to a shell, and {shell} does not "
                    "read quotes as sh does; pass the value in 'env'"
                )
    everywhere = evaluates_everywhere(shell) or filler.unknown
    refuse_hidden_command(command, filler.reading, used, env or {}, everywhere=everywhere)
    return filled


def fill_for_log(command: str, values: Mapping[str, str]) -> str:
    """*command* with its values, without any check. The text is for a log and not for a shell."""
    present = {key: value for key, value in values.items() if "{" + key + "}" in command}
    return _Filler(command, present, checks=False).fill() if present else command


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
    def __init__(
        self,
        text: str,
        values: Mapping[str, str],
        base: str = _PLAIN,
        *,
        checks: bool = True,
        outer: Reading | None = None,
    ) -> None:
        self.text = text
        self.checks = checks
        self.reading = Reading(outer)
        self.values = values
        self.placeholder = re.compile(r"\{(" + "|".join(re.escape(key) for key in values) + r")\}")
        self.stack = [base]
        self.opened = [0]
        self.pending: list[tuple[str, bool, bool]] = []
        self.out: list[str] = []
        self.pos = 0
        self.unknown = False

    def fill(self) -> str:
        while self.pos < len(self.text):
            match = self.placeholder.match(self.text, self.pos)
            if match is not None:
                self.out.append(self._literal(match.group(1), match.end()))
                if self.stack[-1] not in (_SINGLE, _ANSI):
                    self.reading.value(self.values[match.group(1)])
                self.pos = match.end()
            else:
                self._step()
        return "".join(self.out)

    def _take(self, count: int) -> None:
        self.out.append(self.text[self.pos : self.pos + count])
        self.pos += count

    def _enter(self, kind: str, count: int) -> None:
        if kind == _PARAMETER:
            evaluates, prompts = parameter_flags(self.text[self.pos :])
            self.reading.parameter(self.text[self.pos :], evaluates=evaluates, prompts=prompts)
        elif kind in (_ARITHMETIC, _BRACKET):
            self.reading.arithmetic()
        elif kind == _GROUP:
            self.reading.plain("(")
        self.reading.boundary() if kind in _QUOTES else self.reading.begin()
        self.stack.append(kind)
        self.opened.append(self.pos)
        self._take(count)

    def _leave(self, count: int) -> None:
        kind, opened = self.stack.pop(), self.opened.pop()
        if kind == _SINGLE:
            self.reading.literal(self.text[opened + 1 : self.pos], self.placeholder, self.values, escapes=False)
        elif kind == _ANSI:
            self.reading.literal(self.text[opened + 2 : self.pos], self.placeholder, self.values, escapes=True)
        elif kind == _DOUBLE:
            self.reading.boundary()
        elif kind == _PARAMETER:
            self.reading.end_parameter()
        else:
            output = kind in (_SUBSTITUTION, _BACKQUOTE)
            self.reading.end(keep=output or kind == _GROUP, output=output)
            if kind == _GROUP:
                self.reading.plain(")")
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
                if following != "\n":
                    self.reading.escaped(following)
                self._take(2)
            elif self.placeholder.match(self.text, self.pos + 1):
                self.reading.quoted("\\")
                self.out.append("\\\\")
                self.pos += 1
            else:
                self.reading.quoted("\\")
                self._take(1)
        elif char == '"' and kind == _DOUBLE:
            self._leave(1)
        elif char == '"' and kind == _PARAMETER:
            self._enter(_DOUBLE, 1)
        elif char == "}" and kind == _PARAMETER:
            self._leave(1)
        elif not self._expansion(char):
            self.reading.quoted(char)
            self._take(1)

    def _step_in_plain(self, kind: str, char: str) -> None:
        two = self.text[self.pos : self.pos + 2]
        shell_syntax = kind not in (_ARITHMETIC, _BRACKET, _PARAMETER)
        if char == "\\":
            self.unknown = self.unknown or _BACKQUOTE in self.stack
            if two[1:] != "\n":
                self.reading.escaped(two[1:])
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
        elif two == "((" and (
            self._at_word_start() or self.text[self.pos - 1] == "!" or self.text[self.pos - 1].isalpha()
        ):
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
            self.reading.plain(char)
            self._take(1)
            self._heredoc_bodies()
        else:
            if len(self.stack) > 1 and self._at_word_start() and self.text.startswith("case", self.pos):
                self.unknown = True
            self.reading.plain(char)
            self._take(1)

    def _at_word_start(self) -> bool:
        return self.pos == 0 or self.text[self.pos - 1] in _WORD_BREAKS

    def _expansion(self, char: str) -> bool:
        """Enter or leave a substitution that starts or ends here; False when there is none."""
        if char == "`":
            if _BACKQUOTE in self.stack:
                opened = len(self.stack) - 1 - self.stack[::-1].index(_BACKQUOTE)
                self.unknown = self.unknown or opened != len(self.stack) - 1
                while len(self.stack) > opened:
                    self._leave(0)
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
            self.reading.plain("<<<")
            self._take(3)
            return
        match = _HEREDOC_OPERATOR.match(self.text, self.pos)
        if match is None or self.placeholder.search(match.group()) or _BACKQUOTE in self.stack:
            self.unknown = True
            self.reading.plain("<<")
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
                inner = _Filler(body, self.values, _HEREDOC, checks=self.checks, outer=self.reading)
                filled = inner.fill()
                self.reading.include(inner.reading)
                self.unknown = self.unknown or inner.unknown
            else:
                filled = self.placeholder.sub(lambda m: self.values[m.group(1)], body)
            if self.checks and any(self._ends_heredoc(line, name, strips_tabs) for line in filled.split("\n")):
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
        if not self.checks:
            return value if quoted in _QUOTES or quoted == _HEREDOC else shlex.quote(value)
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
