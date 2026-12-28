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
from stabilize.tasks.shell_positions import NUMERIC, UNFIT, in_command, in_parameter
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
_UP_TO_QUOTE = re.compile(r"[^\\'\"`#\n]*")
_ORDINARY = re.compile(r"[A-Za-z0-9_@%+=:,./-]*\Z")
_DOLLAR_QUOTES = re.compile(r"(?:r?bash|zsh|m?ksh\d*|pdksh|oksh|busybox|toybox)[-.\d]*")
_SPECIAL = re.compile(r"[^\w@%+=:,./-]")
_COMMENT = re.compile(r"[^\n]*")
_COMMENT_IN_BACKQUOTES = re.compile(r"(?:\\[^\n]|[^\\`\n])*")
_OPEN_BRACE = re.compile(r"\{\S*\Z")
_DESCRIPTOR = re.compile(r"[0-9]*[<>]")
_NAMED = re.compile(r"\$([A-Za-z_]\w*)")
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
    sh_quotes = quotes_like_sh(shell)
    dollar_quotes = _DOLLAR_QUOTES.fullmatch(shell) is not None
    filler = _Filler(command, present, dollar_quotes=dollar_quotes, sh_quotes=sh_quotes)
    filled = filler.fill()
    used = [(match.group(1), present[match.group(1)]) for match in filler.placeholder.finditer(command)]
    if not sh_quotes:
        for key, value in used:
            if not _ORDINARY.match(value):
                raise PlaceholderError(
                    f"the value of {{{key}}} holds characters that are special to a shell, and {shell} does not "
                    "read quotes as sh does; pass the value in 'env'"
                )
    everywhere = evaluates_everywhere(shell) or filler.unknown
    refuse_hidden_command(command, filler.reading, used, env or {}, everywhere=everywhere, unknown=filler.unknown)
    return filled


def fill_for_log(command: str, values: Mapping[str, str]) -> str:
    """*command* with its values, without any check. The text is for a log and not for a shell."""
    present = {key: value for key, value in values.items() if "{" + key + "}" in command}
    return _Filler(command, present, checks=False).fill() if present else command


class _Filler:
    def __init__(
        self,
        text: str,
        values: Mapping[str, str],
        base: str = _PLAIN,
        *,
        checks: bool = True,
        dollar_quotes: bool = True,
        sh_quotes: bool = True,
        outer: Reading | None = None,
    ) -> None:
        self.text = text
        self.checks = checks
        self.dollar_quotes = dollar_quotes
        self.sh_quotes = sh_quotes
        self.reading = Reading(outer)
        self.values = values
        self.placeholder = re.compile(r"\{(" + "|".join(re.escape(key) for key in values) + r")\}")
        self.stack = [base]
        self.opened = [0]
        self.starts_word = [True]
        self.pending: list[tuple[str, bool, bool, int, int]] = []
        self.out: list[str] = []
        self.pos = 0
        self.joined = 0
        self.joints: list[int] = []
        self.word_goes_on = -1
        self.word_may_go_on = -1
        self.unknown = False

    def fill(self) -> str:
        while self.pos < len(self.text):
            if self.stack[-1] not in (_SINGLE, _ANSI):
                self._join_lines()
                if self.pos == len(self.text):
                    break
            match = self.placeholder.match(self.text, self.pos)
            if match is not None and not any(match.start() < joint < match.end() for joint in self.joints):
                self.out.append(self._literal(match.group(1), match.end()))
                if self.stack[-1] not in (_SINGLE, _ANSI):
                    self.reading.value(self.values[match.group(1)])
                self.pos = match.end()
            else:
                self._step()
        return "".join(self.out)

    def _join_lines(self) -> None:
        """Remove each backslash with a newline behind it, up to the next character that can change the quoting."""
        if self.pos < self.joined:
            return
        end = self.pos
        while True:
            end = _UP_TO_QUOTE.match(self.text, end).end()  # type: ignore[union-attr]
            if not self.text.startswith("\\\n", end):
                break
            self.text = self.text[:end] + self.text[end + 2 :]
            self.joints.append(end)
        self.joined = max(end, self.pos + 1)

    def _take(self, count: int) -> None:
        self.out.append(self.text[self.pos : self.pos + count])
        self.pos += count

    def _enter(self, kind: str, count: int) -> None:
        if kind == _PARAMETER:
            rest = self.text[self.pos :].replace("\\\n", "")
            evaluates, prompts = parameter_flags(rest)
            self.reading.parameter(rest, evaluates=evaluates, prompts=prompts)
            self.unknown = self.unknown or rest[2:3] in tuple(" \t\n|")
        elif kind in (_ARITHMETIC, _BRACKET):
            self.reading.arithmetic()
        elif kind == _GROUP:
            self.reading.plain("(")
        self.reading.boundary() if kind in _QUOTES else self.reading.begin()
        self.starts_word.append(self._at_word_start())
        self.stack.append(kind)
        self.opened.append(self.pos)
        self._take(count)

    def _leave(self, count: int) -> None:
        kind, opened, starts_word = self.stack.pop(), self.opened.pop(), self.starts_word.pop()
        if self.text[opened] != "(":
            self.word_goes_on = self.pos + count
        elif not starts_word:
            self.word_may_go_on = self.pos + count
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
        elif kind in (_SINGLE, _ANSI):
            escapes = char == "\\" and kind == _ANSI
            self.unknown = self.unknown or (char == "`" and _BACKQUOTE in self.stack)
            self.unknown = self.unknown or (escapes and not self.dollar_quotes)
            self._take(2 if escapes else 1)
        elif self._enclosing() in (_DOUBLE, _HEREDOC):
            self._step_in_double(kind, char)
        else:
            self._step_in_plain(kind, char)

    def _step_in_double(self, kind: str, char: str) -> None:
        if char == "\\":
            escapable = "$`\\\n" if self._enclosing() == _HEREDOC else '$`\\\n"'
            following = self.text[self.pos + 1 : self.pos + 2]
            self.unknown = self.unknown or _BACKQUOTE in self.stack
            if following and following in escapable:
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
        shell_syntax = self._enclosing(through=_GROUP) not in (_ARITHMETIC, _BRACKET, _PARAMETER)
        if char == "\\":
            self.unknown = self.unknown or _BACKQUOTE in self.stack
            self.reading.escaped(two[1:])
            self._take(2)
            self.word_goes_on = self.pos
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
        elif kind == _PARAMETER and char in "()":
            self.reading.plain(char)
            self._take(1)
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
        elif char == "#" and shell_syntax and self._at_word_start() and self.pos != self.word_may_go_on:
            self._comment()
        elif two == "<<" and shell_syntax:
            self._heredoc_operator()
        elif char == "\n" and self.pending:
            self.unknown = self.unknown or any(depth != len(self.stack) for *_, depth, _ in self.pending)
            self.reading.plain(char)
            self._take(1)
            self._heredoc_bodies()
        else:
            if len(self.stack) > 1 and self._at_word_start() and self.text.startswith("case", self.pos):
                self.unknown = True
            elif char == "#" and self.pos and (self.pos == self.word_may_go_on or self.text[self.pos - 1] in "<>"):
                self.unknown = self.unknown or shell_syntax
            self.reading.plain(char)
            self._take(1)

    def _at_word_start(self) -> bool:
        if self.pos in (0, self.word_goes_on):
            return self.pos == 0
        return self.text[self.pos - 1] in _WORD_BREAKS

    def _expansion(self, char: str) -> bool:
        """Enter or leave a substitution that starts or ends here; False when there is none."""
        if self.text.startswith("$$", self.pos):
            self.reading.dynamic()
            self._take(3 if self.text.startswith("$${", self.pos) else 2)
            return True
        named = _NAMED.match(self.text, self.pos)
        if named is not None and self.placeholder.match(self.text, named.end()):
            self.reading.variable(named.group(1))
            self.out.append(f"${{{named.group(1)}}}")
            self.pos = named.end()
            return True
        if char == "`":
            if _BACKQUOTE in self.stack:
                opened = len(self.stack) - 1 - self.stack[::-1].index(_BACKQUOTE)
                self.unknown = self.unknown or opened != len(self.stack) - 1
                while len(self.stack) > opened:
                    self._leave(0)
                self._take(1)
                self.word_goes_on = self.pos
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
        """Take the comment. A value in it loses the characters that mean something to a shell."""
        in_backquotes = _BACKQUOTE in self.stack
        rest = _COMMENT_IN_BACKQUOTES if in_backquotes else _COMMENT
        end = rest.match(self.text, self.pos).end()  # type: ignore[union-attr]
        self.unknown = self.unknown or in_backquotes
        self.out.append(
            self.placeholder.sub(lambda m: _SPECIAL.sub(" ", self.values[m.group(1)]), self.text[self.pos : end])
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
        expands = match.group("bare") is not None
        self.pending.append((name, bool(match.group("tabs")), expands, len(self.stack), self.reading.here_document()))
        self._take(len(match.group()))

    def _heredoc_bodies(self) -> None:
        for name, strips_tabs, expands, _, number in self.pending:
            end, behind = self._heredoc_end(name, strips_tabs, expands)
            body = self.text[self.pos : end]
            self.reading.body(body)
            if expands:
                inner = _Filler(
                    body,
                    self.values,
                    _HEREDOC,
                    checks=self.checks,
                    dollar_quotes=self.dollar_quotes,
                    sh_quotes=self.sh_quotes,
                    outer=self.reading,
                )
                filled = inner.fill()
                self.reading.include(inner.reading, number)
                self.unknown = self.unknown or inner.unknown
            else:
                filled = self.placeholder.sub(lambda m: self.values[m.group(1)], body)
                self.reading.note_brackets(body)
                self.reading.document([self.values[key] for key in self.placeholder.findall(body)], number)
            if self.checks and any(self._ends_heredoc(line, name, strips_tabs) for line in filled.split("\n")):
                raise PlaceholderError(f"a placeholder value holds the line {name!r}, which ends the here-document")
            self.out.append(filled)
            self.pos = end
            self._take(behind - end)
        self.pending = []

    def _heredoc_end(self, name: str, strips_tabs: bool, expands: bool) -> tuple[int, int]:
        """Where the body that starts here ends, and where the text behind its last line starts."""
        start = self.pos
        while start < len(self.text):
            line = self._line_at(start)
            end = start + len(line) + 1
            while expands and end < len(self.text) and (len(line) - len(line.rstrip("\\"))) % 2:
                following = self._line_at(end)
                line, end = line[:-1] + following, end + len(following) + 1
            if self._ends_heredoc(line, name, strips_tabs):
                self.unknown = self.unknown or end != start + len(line) + 1
                return start, end
            start = end
        return len(self.text), len(self.text)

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
        if self.stack[depth] == _PARAMETER:
            return in_parameter(self.text, before)
        if self.stack[depth] == _HEREDOC:
            return None
        return in_command(self.text, before, self.text[end:].replace("\\\n", ""), value)

    def _joins_syntax(self, value: str, end: int) -> bool:
        """Whether *value* without quotes is a file descriptor, a part of a brace expansion or a path in zsh."""
        if value.isdigit() and _DESCRIPTOR.match(self.text, end):
            return True
        in_braces = _OPEN_BRACE.search(self.text, max(0, self.pos - 200), self.pos) is not None
        return value.startswith("=") or (in_braces and ("," in value or ".." in value))

    def _literal(self, key: str, end: int) -> str:
        """The value of *key* in the form the shell reads back as that value in the present state."""
        value = self.values[key]
        kind = self.stack[-1]
        quoted = self._enclosing() if kind == _PARAMETER else kind
        if not self.checks:
            return value if quoted in _QUOTES or quoted == _HEREDOC else shlex.quote(value)
        evaluated = NUMERIC if self._in_arithmetic() else self._evaluated_word(value, end)
        if evaluated is not None and not evaluated.match(value):
            raise PlaceholderError(f"the value of {{{key}}} {UNFIT[evaluated]}, and the shell evaluates it there")
        plain = _ORDINARY.match(value) and (value or _BACKQUOTE not in self.stack)
        if (self.unknown or (kind == _PARAMETER and quoted != _PLAIN)) and not plain:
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
            if self.sh_quotes and not self.unknown and text == value and self._joins_syntax(value, end):
                text = f"'{value}'"
        for depth in range(len(self.stack) - 1, -1, -1):
            if self.stack[depth] == _BACKQUOTE:
                special = r'([\\$`"])' if self._enclosing(depth) == _DOUBLE else r"([\\$`])"
                text = re.sub(special, r"\\\1", text)
        return text
