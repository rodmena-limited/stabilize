"""The words of a shell command without their quotes, and what its variables can hold.

``Reading`` collects a command the way the shell sees it once the quotes are gone. ``text`` gives it with a mark
for each expansion. ``variants`` replaces the expansions by the texts that the command itself assigns to its
variables, so that ``c=let; $c x`` also reads as ``let x``.
"""

from __future__ import annotations

import codecs
import itertools
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

DYNAMIC = "\x02"
MASKED = "\x01"
PARENTHESIS = "\x03"
COMPUTED = "\x04"

_NAME, _END, _VALUE, _OUTPUT, _LITERAL, _SCOPE, _TEST = (chr(0xE000 + number) for number in range(7))
_PRIVATE = re.compile("[\x01-\x04\ue000-\ue00f]")

NAMING = "declare|typeset|local|export|readonly|unset|read|mapfile|readarray|getopts|vared"
BUILTINS = f"{NAMING}|let|integer|nameref|float|printf|test|wait|compgen|complete"
_SYNTAX = frozenset(" \t\n;&|()<>[]{}#!")
_OPTIONS = ("-v", "-i", "-a", "-A", "-n", "-p", "-np", "-W", "-xi", "--", "[", "[[")
_LONGEST, _LIMIT, _DEPTH = 200, 48, 4

_VARIABLE = re.compile(rf"{_NAME}(?P<name>[A-Za-z_]\w*|[0-9@*])?(?:{MASKED}|[?$!#-])?{_END}?")
_PARAMETER = re.compile(r"\$\{(?P<name>[A-Za-z_]\w*|[0-9]|[@*])(?:\[[^\]]*\])?(?P<rest>\}|:?[-=+])")
_REFERENCE = re.compile(rf"[{_LITERAL}{_SCOPE}][0-9]+{_END}")
_TOKEN = re.compile(
    rf"{_VARIABLE.pattern}|(?P<kind>[{_VALUE}{_OUTPUT}{_LITERAL}{_SCOPE}])(?P<index>[0-9]+){_END}|{_END}"
)
_BEFORE = rf"(?:^|[\s;&|({{}}!{_END}])"
_ASSIGNMENT = re.compile(
    rf"{_BEFORE}(?P<name>[A-Za-z_]\w*)(?:\[[^\]\s]*\])?(?P<more>\+?)="
    rf"(?P<value>\({_SCOPE}[0-9]+{_END}\)|[^\s;&|()<>]*)",
    re.MULTILINE,
)
_LOOP = re.compile(rf"{_BEFORE}(?:for|select)\s+(?P<name>[A-Za-z_]\w*)\s+in\s(?P<words>[^;\n]*)", re.MULTILINE)
_ARGUMENTS = re.compile(rf"{_BEFORE}set\s(?P<words>[^;&|\n]*)", re.MULTILINE)
_FILLED = re.compile(rf"{_BEFORE}(?:read|mapfile|readarray|getopts|printf)\s(?P<words>[^;&|\n<]*)", re.MULTILINE)
_COMMAND = re.compile(r"[^;&|\n]+")


def _without_escapes(text: str) -> str:
    try:
        return codecs.decode(text.encode("latin-1", "backslashreplace"), "unicode_escape")
    except ValueError:
        return DYNAMIC


def _matters(text: str) -> bool:
    """Whether *text* can be a part of a word that makes a shell evaluate a variable."""
    words = text.split()
    return not words or any(any(word in known for known in (*BUILTINS.split("|"), *_OPTIONS)) for word in words)


class Reading:
    """The words of a command without their quotes.

    In ``text`` an expansion or a placeholder is ``DYNAMIC``. Inside quotes an opening parenthesis is
    ``PARENTHESIS`` and any other character that is syntax elsewhere ``MASKED``. The body of a substitution or
    a group is a text of its own.
    """

    def __init__(self, outer: Reading | None = None) -> None:
        self.evaluates = False
        self.prompts = False
        self._open: list[list[str]] = [[]]
        self._closed: list[str] = outer._closed if outer else []
        self._literals: list[str] = outer._literals if outer else []
        self._values: list[str] = outer._values if outer else []
        self._defaults: list[tuple[str, str]] = outer._defaults if outer else []
        self._parameters: list[str | None] = []

    def _add(self, text: str) -> None:
        self._open[-1].append(text)

    def boundary(self) -> None:
        """Quotes begin or end here, and a name in front of them is complete."""
        self._add(_END)

    def plain(self, char: str) -> None:
        self._add(_NAME if char == "$" else _PRIVATE.sub(MASKED, char))

    def quoted(self, char: str) -> None:
        if char in "$`":
            self._add(_NAME)
        elif char == "[":
            self._add(_TEST)
        else:
            self._add(PARENTHESIS if char == "(" else MASKED if char in _SYNTAX else _PRIVATE.sub(MASKED, char))

    def escaped(self, char: str) -> None:
        """A character behind a backslash."""
        self._add(_END)
        self._add(DYNAMIC) if char in "$`" else self.quoted(char)

    def dynamic(self) -> None:
        self._add(DYNAMIC)

    def value(self, text: str) -> None:
        """A placeholder with the value *text*."""
        self._values.append(text if len(text) <= _LONGEST and re.fullmatch(r"[\w\s\[-]*", text) else DYNAMIC)
        self._add(f"{_VALUE}{len(self._values) - 1}{_END}")

    def literal(self, text: str, placeholder: re.Pattern[str], values: Mapping[str, str], *, escapes: bool) -> None:
        """A text between single quotes, or between ``$'`` and ``'`` with *escapes*."""
        self.boundary()
        pieces = placeholder.split(text)
        texts = [_without_escapes(piece) if escapes else piece for piece in pieces[::2]]
        if any(char.isspace() for char in "".join(texts)):
            self._add(PARENTHESIS if texts[0].lstrip().startswith("(") else MASKED)
            self._literals.append(DYNAMIC.join(texts))
            self._add(f"{_LITERAL}{len(self._literals) - 1}{_END}")
            if len(pieces) > 1 or any(char in piece for piece in texts for char in "$`" + DYNAMIC):
                self.dynamic()
            return
        for number, piece in enumerate(texts):
            if number:
                self.value(values[pieces[2 * number - 1]])
            for char in piece:
                self._add(DYNAMIC) if char in "$`" + DYNAMIC else self.quoted(char)

    def parameter(self, text: str, *, evaluates: bool, prompts: bool) -> None:
        """The start of ``${...}``, which *text* begins with."""
        match = _PARAMETER.match(text)
        self._add(f"{_NAME}{match['name']}{_END}" if match else DYNAMIC)
        self._parameters.append(match["name"] if match and match["rest"] != "}" else None)
        self.evaluates = self.evaluates or evaluates
        self.prompts = self.prompts or prompts

    def end_parameter(self) -> None:
        name, text = self._parameters.pop(), "".join(self._open.pop())
        if name is not None:
            self._defaults.append((name, re.sub(r"\A[^-=+]*[-=+]", "", text)))

    def arithmetic(self) -> None:
        self.dynamic()
        self.evaluates = True

    def begin(self) -> None:
        self._open.append([])

    def end(self, *, keep: bool, output: bool = False) -> None:
        """The end of the inner text. With *output* it is a substitution, else a group."""
        text = "".join(self._open.pop())
        if keep:
            self._closed.append(text)
            self._add(f"{_OUTPUT if output else _SCOPE}{len(self._closed) - 1}{_END}")

    def include(self, other: Reading) -> None:
        """Add the flags of a here-document that was read with this reading as its *outer* one."""
        self.evaluates = self.evaluates or other.evaluates
        self.prompts = self.prompts or other.prompts

    def _all(self) -> str:
        text = "\n".join([*self._closed, *("".join(scope) for scope in self._open)])
        return re.sub(rf"(?<![^\s;&|({{!{_END}]){_TEST}(?={_END}*(?:[\s;&|)]|\Z))", "[", text).replace(_TEST, MASKED)

    def text(self) -> str:
        text = _VARIABLE.sub(DYNAMIC, _REFERENCE.sub("", self._all()))
        return re.sub(rf"[{_VALUE}{_OUTPUT}][0-9]+{_END}", DYNAMIC, text).replace(_END, "")

    def variants(self, env: Mapping[str, str]) -> str:
        """The commands with the texts that their variables can hold, one spelling in each line.

        *env* holds the variables that the command is started with.
        """
        text = self._all()
        holds = self._assigned(text)
        for name, value in env.items():
            holds.setdefault(name, []).append(_PRIVATE.sub(MASKED, str(value)))
        lines: dict[str, None] = {}
        for command in _COMMAND.findall(text):
            for empty in (True, False):
                lines.update(dict.fromkeys(self._spellings(command, holds, empty=empty)))
        return "\n".join(lines)

    def _assigned(self, text: str) -> dict[str, list[str]]:
        holds: dict[str, list[str]] = {}
        for match in _ASSIGNMENT.finditer(text):
            earlier, value = holds.setdefault(match["name"], []), match["value"]
            scope = re.match(rf"\({_SCOPE}([0-9]+){_END}", value)
            value = self._closed[int(scope[1])] if scope else value
            earlier.append(earlier[-1] + (" " if scope else "") + value if match["more"] and earlier else value)
            earlier.extend(value.split() if scope else ())
        for name, default in self._defaults:
            holds.setdefault(name, []).append(default)
        for match in _LOOP.finditer(text):
            holds.setdefault(match["name"], []).extend(match["words"].split())
        for match in _ARGUMENTS.finditer(text):
            words = match["words"].split()
            for number, word in enumerate(words[1:] if words[:1] == ["--"] else words, 1):
                holds.setdefault(str(number), []).append(word)
            holds.setdefault("@", []).append(match["words"])
            holds.setdefault("*", []).append(match["words"])
        for match in _FILLED.finditer(text):
            for word in re.findall(r"[A-Za-z_]\w*", match["words"]):
                holds.setdefault(word, []).append(COMPUTED)
        return holds

    def _spellings(self, text: str, holds: dict[str, list[str]], *, empty: bool, depth: int = 0) -> Sequence[str]:
        parts: list[Sequence[str]] = []
        last = 0
        for match in _TOKEN.finditer(text):
            before, after = text[last : match.start()], text[match.end() : match.end() + 1]
            parts.append((before,))
            alone = (not before or before[-1].isspace()) and (not after or after.isspace())
            last = match.end()
            parts.append(self._options(match, holds, depth, unknown="" if empty or not alone else DYNAMIC, empty=empty))
        parts.append((text[last:],))
        return [_shortened("".join(words)) for words in itertools.islice(itertools.product(*parts), _LIMIT)]

    def _options(
        self, match: re.Match[str], holds: dict[str, list[str]], depth: int, *, unknown: str, empty: bool
    ) -> Sequence[str]:
        kind, index = match["kind"], match["index"]
        if kind == _VALUE:
            return (self._values[int(index)],)
        if kind == _LITERAL:
            return (self._literals[int(index)],) if depth else ("",)
        if kind == _OUTPUT:
            return ("",) if empty or not self._closed[int(index)].strip() else (COMPUTED,)
        if kind == _SCOPE or not match.group().startswith(_NAME):
            return ("",)
        known = holds.get(match["name"] or "", ())
        if not known or depth == _DEPTH:
            return (unknown,)
        return _distinct(
            spelling
            for held in known
            for spelling in self._spellings(held.replace(MASKED, " "), holds, empty=empty, depth=depth + 1)
        )


def _shortened(text: str) -> str:
    return text if len(text) <= _LONGEST * 5 else text[: _LONGEST * 5]


def _distinct(texts: Iterable[str]) -> Sequence[str]:
    """The texts that matter, and one mark for all the others."""
    kept: dict[str, None] = {}
    for text in texts:
        marks = "".join(mark for mark in (COMPUTED, DYNAMIC) if mark in text)
        kept[text if _matters(text.replace(DYNAMIC, "").replace(COMPUTED, "")) else marks or MASKED] = None
    return list(kept)
