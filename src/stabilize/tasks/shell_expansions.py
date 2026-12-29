"""Reads the words of a shell command: quotes, expansions and arithmetic."""

from __future__ import annotations

import re
from typing import Self

from stabilize.tasks.shell_escapes import without_escapes
from stabilize.tasks.shell_parts import (
    ARITHMETIC,
    COMMAND,
    PROCESS,
    TEXT,
    VALUE,
    VARIABLE,
    Part,
    Redirect,
    Script,
    UnreadableError,
    Word,
    joined,
)

BREAKS = " \t\n;&|()<>"
MARK = "\ue000"
MARKED = re.compile("\ue000([0-9]+)\ue001")
NAME = re.compile(r"[A-Za-z_]\w*", re.ASCII)
_OTHER_LETTER = re.compile(r"\$\{?[!#]?\w*[^\x00-\x7f\ue000]")
_PLAIN = re.compile(r"[^\s;&|()<>'\"\\$`{\ue000]+")
_ESCAPED_QUOTES = re.compile(r"\$'((?:[^'\\]|\\[\s\S])*)'")
_PARAMETER = re.compile(r"[A-Za-z_]\w*|\d+|[@*#?$!-]", re.ASCII)
_LENGTH = re.compile(r"#(\w+|[@*])(?:\[[@*]\])?\}", re.ASCII)
_ELEMENT_LENGTH = re.compile(r"#([A-Za-z_]\w*)\[", re.ASCII)
_NAMES = re.compile(r"!([A-Za-z_]\w*)(?:\[[@*]\]|[@*])\}", re.ASCII)
_INDIRECT = re.compile(r"!([A-Za-z_]\w*|\d+|[#?])\}", re.ASCII)
_OPERATOR = re.compile(r":[-=+?]|[-=+?]|:|##?|%%?|//?|\^\^?|,,?|~~?|@[A-Za-z]")
_NUMBER_START = re.compile(r"\s*\(?\s*[-+]?[0-9]")
_BEHIND_OPERATOR = re.compile(r"[\w./\"'$-]")
_OVER_LINES = re.compile(r"(?![0-9])(?:[\w./:,%@#-]|\\\n)+")
_NUL = re.compile(r"\\(?:0{1,3}(?![0-7])|x0{1,2}(?![0-9A-Fa-f])|[uU]0+(?![0-9A-Fa-f])|c@)")


class Expansions:
    """Reads words from *text*.

    *placeholder* finds the values, and *others* holds the parts that marks stand for. A *small* shell such as dash can
    take ``((`` for two parentheses and ``[[`` for the name of a program.
    """

    def __init__(
        self,
        text: str,
        placeholder: re.Pattern[str],
        values: dict[str, str],
        *,
        sh: bool = False,
        foreign: bool = False,
        small: bool = False,
        others: list[Part] | None = None,
    ) -> None:
        self.text = text
        self.pos = 0
        self.placeholder = placeholder
        self.values = values
        self.sh = sh
        self.foreign = foreign
        self.small = small or sh
        self.others = others if others is not None else []
        self.places: list[str] = []
        self.pending: list[tuple[Redirect, str, bool, bool]] = []
        self.waiting = 0
        self.depth = 0

    def inner(self, text: str) -> Self:
        reader = type(self)(text, self.placeholder, self.values, sh=self.sh, foreign=self.foreign, others=self.others)
        reader.small = self.small
        reader.places = self.places
        reader.depth = self.depth + 1
        if reader.depth > 40:
            raise UnreadableError("nested too deeply")
        return reader

    def script(self, ends: frozenset[str]) -> Script:
        raise NotImplementedError

    def whole(self) -> Script:
        raise NotImplementedError

    def at(self, text: str) -> bool:
        return self.text.startswith(text, self.pos)

    def go_on(self) -> None:
        """Refuse a backslash and a line end here if they stand inside a word or an operator, such as ``((``."""
        before, end = self.text[self.pos - 1 : self.pos], self.pos
        while self.text.startswith("\\\n", end):
            end += 2
        after = self.text[end : end + 1]
        if before.strip() and after.strip() and not (before in ";&|(" and _BEHIND_OPERATOR.match(after)):
            raise UnreadableError("a word or an operator over two lines")

    def ended(self) -> bool:
        return self.pos >= len(self.text)

    def word(self, *, pattern: bool = False, expression: bool = False, argument: bool = False) -> Word:
        """The word that starts here. *pattern* takes groups such as ``+(a|b)``, and *expression* any group.

        A plain *argument* can go on behind a backslash and a line end.
        """
        parts: list[Part] = []
        start = self.pos
        while not self.ended():
            char = self.text[self.pos]
            plain = _PLAIN.match(self.text, self.pos)
            if plain is not None:
                parts.append(Part(TEXT, plain.group()))
                self.pos = plain.end()
            elif char == "\\":
                following = self.text[self.pos + 1 : self.pos + 2]
                if following != "\n":
                    parts.append(Part(TEXT, following or "\\", True))
                elif not (argument and _OVER_LINES.fullmatch(self.text, start, self.pos + 3)):
                    self.go_on()
                self.pos += 2
            elif char == MARK or self.placeholder.match(self.text, self.pos):
                parts.append(self.given("plain"))
            elif char in "$`" or self.at("<(") or self.at(">("):
                parts += self.expansion("plain")
            elif char in "'\"":
                parts += self.quotes()
            elif char == "|" and expression:
                parts.append(Part(TEXT, char))
                self.pos += 1
            elif char == "(" and (expression or (pattern and self.text[self.pos - 1 : self.pos] in tuple("?*+@!"))):
                self.pos += 1
                parts += [Part(TEXT, "("), *self.group()]
            elif char in BREAKS:
                break
            else:
                parts.append(Part(TEXT, char))
                self.pos += 1
        if self.pos == start:
            raise UnreadableError(f"unexpected {self.text[self.pos : self.pos + 1]!r}")
        if self.at("(") and (pattern or any(part.kind != TEXT or part.quoted for part in parts)):
            raise UnreadableError("a parenthesis in a word")
        return joined(parts) or (Part(TEXT, "", True),)

    def group(self) -> list[Part]:
        """The rest of a group in a pattern, with its closing parenthesis."""
        parts: list[Part] = []
        while not self.at(")"):
            if self.ended() or self.at("\n"):
                raise UnreadableError("no end of a group")
            if self.text[self.pos] in " \t|&;<>(":
                parts.append(Part(TEXT, self.text[self.pos]))
                self.pos += 1
                if parts[-1].text == "(":
                    parts += self.group()
            else:
                parts += self.word(expression=True)
        self.pos += 1
        return [*parts, Part(TEXT, ")")]

    def given(self, place: str) -> Part:
        """The placeholder or the mark that starts here."""
        mark = MARKED.match(self.text, self.pos)
        if mark is not None:
            self.pos = mark.end()
            return self.others[int(mark[1])]
        match = self.placeholder.match(self.text, self.pos)
        if match is None:
            raise UnreadableError("a character that stands for something else")
        self.pos = match.end()
        self.places.append(place)
        return Part(VALUE, match[1], True)

    def split(self, text: str, place: str) -> Word:
        """*text* between quotes, with the values in it."""
        escapes = place == "ansi"
        parts: list[Part] = []
        pos = 0
        for match in re.finditer(f"{self.placeholder.pattern}|{MARKED.pattern}", text):
            if escapes and (match.start() - len(text[pos : match.start()].rstrip("\\"))) % 2:
                raise UnreadableError("a value behind a backslash")
            parts.append(Part(TEXT, text[pos : match.start()], True))
            if match.group()[0] == MARK:
                parts.append(self.others[int(match.group()[1:-1])])
            else:
                self.places.append(place)
                parts.append(Part(VALUE, match[1], True))
            pos = match.end()
        parts.append(Part(TEXT, text[pos:], True))
        if escapes:
            if _NUL.search(text):
                raise UnreadableError("a NUL character")
            parts = [part._replace(text=without_escapes(part.text)) if part.kind == TEXT else part for part in parts]
        return joined(parts) or (Part(TEXT, "", True),)

    def quotes(self) -> Word:
        if self.at("'"):
            end = self.text.find("'", self.pos + 1)
            if end < 0:
                raise UnreadableError("no end of the quotes")
            text = self.text[self.pos + 1 : end]
            self.pos = end + 1
            return self.split(text, "single")
        self.pos += 1
        parts = self.document('"')
        self.pos += 1
        return parts or (Part(TEXT, "", True),)

    def escaped_quotes(self) -> Word:
        """The text between ``$'`` and ``'``."""
        match = _ESCAPED_QUOTES.match(self.text, self.pos)
        if match is None or self.sh:
            raise UnreadableError("quotes with escapes")
        self.pos = match.end()
        return self.split(match[1], "ansi")

    def document(self, end: str = "") -> Word:
        """The text up to *end*, or the whole text of a here-document when *end* is empty."""
        parts: list[Part] = []
        place = "double" if end else "heredoc"
        while True:
            if self.ended():
                if end:
                    raise UnreadableError("no end of the quotes")
                return joined(parts)
            char = self.text[self.pos]
            if char == end:
                return joined(parts)
            if char == "\\":
                following = self.text[self.pos + 1 : self.pos + 2]
                if following and following in ('$`\\\n"' if end else "$`\\\n"):
                    parts.append(Part(TEXT, "" if following == "\n" else following, True))
                    self.pos += 2
                else:
                    parts.append(Part(TEXT, "\\", True))
                    self.pos += 1
            elif char == MARK or self.placeholder.match(self.text, self.pos):
                parts.append(self.given(place))
            elif char in "$`":
                parts += self.expansion(place)
            else:
                following_end = self.pos + 1
                while following_end < len(self.text) and self.text[following_end] not in '\\"$`{\ue000':
                    following_end += 1
                parts.append(Part(TEXT, self.text[self.pos : following_end], True))
                self.pos = following_end

    def expansion(self, place: str) -> Word:
        """The expansion that starts here, or the character ``$``. *place* is ``plain``, ``double`` or ``heredoc``."""
        text, quoted = self.text, place != "plain"
        first, following = text[self.pos], text[self.pos + 1 : self.pos + 2]
        if following == "\\" and text.startswith("\n", self.pos + 2):
            raise UnreadableError("an expansion over two lines")
        if _OTHER_LETTER.match(text, self.pos):
            raise UnreadableError("a letter that only some languages take for a part of a name")
        if first == "`":
            return (self.backquotes(quoted),)
        if first in "<>":
            self.pos += 2
            return (Part(PROCESS, quoted=quoted, operator=first, script=self.substitution()),)
        if following == "(":
            is_arithmetic = text.startswith("((", self.pos + 1)
            self.pos += 3 if is_arithmetic else 2
            if is_arithmetic:
                return (Part(ARITHMETIC, quoted=quoted, word=self.arithmetic("))")),)
            return (Part(COMMAND, quoted=quoted, script=self.substitution()),)
        if following == "{":
            self.pos += 2
            return (self.parameter(place),)
        if following == "[":
            self.pos += 2
            return (Part(ARITHMETIC, quoted=quoted, word=self.arithmetic("]")),)
        if following == "'" and not quoted:
            return self.escaped_quotes()
        if following == '"' and not quoted:
            self.pos += 1
            return joined([Part(TEXT, "$", True), *self.quotes()]) if self.sh or self.foreign else self.quotes()
        name = NAME.match(text, self.pos + 1)
        if name is not None or (following and following in "0123456789@*#?!$-"):
            self.pos = name.end() if name else self.pos + 2
            behind = text[self.pos : self.pos + 1]
            if self.at("\\\n"):
                self.go_on()
            if self.foreign and (behind == "[" or re.match(r":[A-Za-z&]", text[self.pos :])):
                raise UnreadableError("an expansion that goes on")
            if self.foreign and following == "#" and (behind in tuple("{@*") or behind.isalnum() or behind == "_"):
                raise UnreadableError("a length without braces")
            return (Part(VARIABLE, name.group() if name else following, quoted),)
        if self.foreign and following in tuple("=~^+:"):
            raise UnreadableError("an expansion of another shell")
        self.pos += 1
        return (Part(TEXT, "$", True),)

    def substitution(self) -> Script:
        """The commands up to a closing parenthesis, which is taken."""
        pending, self.pending = self.pending, []
        self.waiting += bool(pending)
        script = self.script(frozenset({")"}))
        self.pos += 1
        if self.pending:
            raise UnreadableError("a here-document without a line")
        self.waiting -= bool(pending)
        self.pending = pending
        return script

    def backquotes(self, quoted: bool) -> Part:
        end = self.text.find("`", self.pos + 1)
        body = self.text[self.pos + 1 : end]
        if end < 0 or "\\" in body or "<<" in body or self.pending:
            raise UnreadableError("a backslash or a here-document in backquotes")
        self.pos = end + 1
        return Part(COMMAND, quoted=quoted, script=self.inner(body).whole())

    def parameter(self, place: str) -> Part:
        """The expansion behind ``${``, with its closing brace."""
        quoted = place != "plain"
        if self.text[self.pos : self.pos + 1] in tuple(" \t\n|(\\"):
            raise UnreadableError("a function substitution or a flag")
        for pattern, operator in ((_LENGTH, "length"), (_NAMES, "names"), (_INDIRECT, "indirect")):
            match = pattern.match(self.text, self.pos)
            if match is not None:
                self.pos = match.end()
                is_list = operator == "names" and match.group().endswith("]}")
                return Part(VARIABLE, match[1], quoted, "keys" if is_list else operator)
        match = _ELEMENT_LENGTH.match(self.text, self.pos)
        if match is not None:
            self.pos = match.end()
            index = self.arithmetic("]")
            self.close()
            return Part(VARIABLE, match[1], quoted, "length", key=index)
        name = _PARAMETER.match(self.text, self.pos)
        if name is None:
            raise UnreadableError("no name")
        self.pos = name.end()
        key: Word | None = None
        if self.at("[@]") or self.at("[*]"):
            key = (Part(TEXT, self.text[self.pos + 1]),)
            self.pos += 3
        elif self.at("["):
            self.pos += 1
            key = self.arithmetic("]")
        if self.at("}"):
            self.pos += 1
            return Part(VARIABLE, name.group(), quoted, key=key)
        found = _OPERATOR.match(self.text, self.pos)
        if found is None or (name.group() == "!" and found.group()[0] in "#?"):
            raise UnreadableError("an unknown expansion")
        operator = found.group()
        self.pos = found.end()
        if self.at("\\\n"):
            raise UnreadableError("an operator over two lines")
        word: Word = ()
        other: Word = ()
        if operator == ":":
            if self.foreign and _NUMBER_START.match(self.text, self.pos) is None:
                raise UnreadableError("a modifier")
            word = self.arithmetic(":")
            if self.at(":"):
                self.pos += 1
                other = self.arithmetic("}")
        elif operator in ("/", "//"):
            word = self.operand("/}", place, pattern=True)
            if self.at("/"):
                self.pos += 1
                other = self.operand("}", place, pattern=True)
        elif operator[0] != "@":
            word = self.operand("}", place, pattern=operator[0] in "#%^,~")
        self.close()
        return Part(VARIABLE, name.group(), quoted, operator, word, other, key)

    def close(self) -> None:
        if not self.at("}"):
            raise UnreadableError("no closing brace")
        self.pos += 1

    def operand(self, ends: str, place: str, *, pattern: bool) -> Word:
        """The text in ``${...}`` up to one of *ends*, which stays."""
        parts: list[Part] = []
        quoted = place != "plain"
        first = self.pos
        while not self.ended():
            char = self.text[self.pos]
            if char in ends and (char == "}" or self.pos > first):
                return joined(parts)
            if char == "\\":
                following = self.text[self.pos + 1 : self.pos + 2]
                self.pos += 2
                if quoted and following not in tuple('$`"\\\n}/'):
                    parts.append(Part(TEXT, "\\", True))
                if following != "\n":
                    parts.append(Part(TEXT, following, True))
            elif char == MARK or self.placeholder.match(self.text, self.pos):
                parts.append(self.given(place))
            elif self.at("$'"):
                if place == "heredoc" or (quoted and not pattern):
                    raise UnreadableError("quotes in an expansion")
                parts += self.escaped_quotes()
            elif char in "$`":
                parts += self.expansion(place)
            elif char == '"' or (char == "'" and (pattern or not quoted)):
                if place == "heredoc":
                    raise UnreadableError("quotes in an expansion")
                parts += self.quotes()
            elif not quoted and (self.at("<(") or self.at(">(")):
                raise UnreadableError("a process in an expansion")
            else:
                parts.append(Part(TEXT, char, quoted and not pattern))
                self.pos += 1
        raise UnreadableError("no end of an expansion")

    def arithmetic(self, end: str) -> Word:
        """The text up to *end*, which is ``))``, ``]``, ``:`` or ``}``. The last two stay."""
        parts: list[Part] = []
        depth = 0
        while not self.ended():
            char = self.text[self.pos]
            if char == ")" and depth == 0:
                if end != "))" or not self.at("))"):
                    raise UnreadableError("a parenthesis in arithmetic")
                self.pos += 2
                return joined(parts)
            if char == "]":
                if end != "]" or depth:
                    raise UnreadableError("a bracket in arithmetic")
                self.pos += 1
                return joined(parts)
            if depth == 0 and end in ":}" and char in (end, "}"):
                return joined(parts)
            if char == "?" and end == ":":
                raise UnreadableError("a condition in an offset")
            if char == "\n" and (self.pending or self.waiting):
                raise UnreadableError("a here-document waits outside")
            if char == "[":
                self.pos += 1
                parts += [Part(TEXT, "["), *self.arithmetic("]"), Part(TEXT, "]")]
            elif char == "\\":
                following = self.text[self.pos + 1 : self.pos + 2]
                if following == "\n":
                    self.go_on()
                parts.append(Part(TEXT, "" if following == "\n" else following, True))
                self.pos += 2
            elif char == MARK or self.placeholder.match(self.text, self.pos):
                parts.append(self.given("plain"))
            elif char in "$`":
                parts += self.expansion("plain")
            elif char in "'\"":
                parts += self.quotes()
            else:
                depth += {"(": 1, ")": -1}.get(char, 0)
                parts.append(Part(TEXT, char))
                self.pos += 1
        raise UnreadableError("no end of arithmetic")
