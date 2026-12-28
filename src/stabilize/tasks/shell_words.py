"""The words of a shell command without their quotes, and what its variables can hold.

``Reading`` collects a command the way the shell sees it once the quotes are gone. ``text`` gives it with a mark
for each expansion. ``variants`` replaces the expansions by the texts that the command itself assigns to its
variables, so that ``c=let; $c x`` also reads as ``let x``.
"""

from __future__ import annotations

import codecs
import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_variables import (
    COMPUTED,
    DYNAMIC,
    END,
    LITERAL,
    LONGEST,
    MASKED,
    NAME,
    OUTPUT,
    PARENTHESIS,
    PRIVATE,
    SCOPE,
    TEST,
    VALUE,
    VARIABLE,
    Variables,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

_SYNTAX = frozenset(" \t\n;&|()<>[]{}#!")

_PARAMETER = re.compile(r"\$\{(?P<name>[A-Za-z_]\w*|[0-9]|[@*])(?:\[[^\]]*\])?(?P<rest>\}|:?[-=+])")
_REFERENCE = re.compile(rf"[{LITERAL}{SCOPE}][0-9]+{END}")
_COMMAND = re.compile(r"[^;&|\n]+")
_TEST_COMMAND = re.compile(rf"(?<![^\s;&|({{!{END}]){TEST}(?={END}*(?:[\s;&|)]|\Z))")
_TEST_EXPRESSION = re.compile(
    r"(?:^|[;&|({!]|(?<![\w-])(?:if|elif|while|until|then|do|else|time))[ \t]*(\[\[\s(?:(?!\s\]\])[\s\S])*\s\]\])",
    re.MULTILINE,
)
_SEPARATOR = re.compile(r"[;&|\n]")
_GROUP = re.compile(rf"{SCOPE}([0-9]+){END}")
_BRACES = re.compile(r"[^\s;&|()<>]*\{[^\s{}]*(?:,|\.\.)[^\s{}]*\}[^\s;&|()<>]*")
_UNMASKED = str.maketrans({END: None, MASKED: " ", PARENTHESIS: "("})
_STARTS_WITH_EXPANSION = re.compile(f"{END}{END}{DYNAMIC}")
_WRITTEN_SPACE = re.compile(r"\\+[ntrvf]")
_QUOTES = re.compile(r"\\+\n?|['\"]")
_EXPANSION = re.compile(r"\$(?:\w+|[@*#?!$-]|\{[^}]*\}|\([^()]*\))")
_READABLE = re.compile(r"[\w\[-]")
_TEST_WORD = re.compile(r"(?:^|(?<=[\s;&|({!]))\[\[?(?=\s|\Z)", re.MULTILINE)
_PRINTED = re.compile(
    r"\s*(?:(?:then|do|else|if|while|!|\{)\s+)*"
    rf"(?:echo|:|jq|e?grep|printf(?=\s+[^-\s{{{DYNAMIC}{COMPUTED}{NAME}{VALUE}{OUTPUT}]))\s"
)
_COMES_BACK = re.compile(
    r"(?<!\|)\|(?!\|)|>(?!\s*(?:&\s*[0-9-]|/dev/null(?![\w/])))|\w\s*\(|\b(?:function|exec|coproc|alias)\b"
)


def _hidden(texts: str) -> str:
    """*texts* with a mark for each variable, and without the references to other texts."""
    return VARIABLE.sub(DYNAMIC, _REFERENCE.sub("", texts))


def _without_escapes(text: str) -> str:
    try:
        return codecs.decode(text.encode("latin-1", "backslashreplace"), "unicode_escape")
    except ValueError:
        return DYNAMIC


class Reading:
    """The words of a command without their quotes.

    In ``text`` an expansion or a placeholder is ``DYNAMIC``. Inside quotes an opening parenthesis is
    ``PARENTHESIS`` and any other character that is syntax elsewhere ``MASKED``. The body of a substitution or
    a group is a text of its own.
    """

    def __init__(self, outer: Reading | None = None) -> None:
        self.evaluates = False
        self.prompts = False
        self._brackets = False
        self._open: list[list[str]] = [[]]
        self._closed: list[str] = outer._closed if outer else []
        self._literals: list[str] = outer._literals if outer else []
        self._values: list[str] = outer._values if outer else []
        self._defaults: list[tuple[str, str]] = outer._defaults if outer else []
        self._parameters: list[str | None] = []
        self._bodies: list[str] = outer._bodies if outer else []

    def _add(self, text: str) -> None:
        self._open[-1].append(text)

    def boundary(self) -> None:
        """Quotes begin or end here, and a name in front of them is complete."""
        self._add(END)

    def plain(self, char: str) -> None:
        self._add(NAME if char == "$" else PRIVATE.sub(MASKED, char))

    def quoted(self, char: str) -> None:
        if char in "$`":
            self._add(NAME)
        elif char == "[":
            self._add(TEST)
        else:
            self._add(PARENTHESIS if char == "(" else MASKED if char in _SYNTAX else PRIVATE.sub(MASKED, char))

    def escaped(self, char: str) -> None:
        """A character behind a backslash."""
        self._add(END)
        self._add(DYNAMIC) if char in "$`" else self.quoted(char)

    def variable(self, name: str) -> None:
        self._add(f"{NAME}{name}{END}")

    def dynamic(self) -> None:
        self._add(DYNAMIC)

    def value(self, text: str) -> None:
        """A placeholder with the value *text*."""
        known = PRIVATE.sub(MASKED, text[:LONGEST])
        known = "".join(DYNAMIC if char in "$`" else char if _READABLE.match(char) else MASKED for char in known)
        self._values.append(known + DYNAMIC if len(text) > LONGEST else known)
        self._add(f"{VALUE}{len(self._values) - 1}{END}")

    def literal(self, text: str, placeholder: re.Pattern[str], values: Mapping[str, str], *, escapes: bool) -> None:
        """A text between single quotes, or between ``$'`` and ``'`` with *escapes*."""
        self.boundary()
        pieces = placeholder.split(text)
        texts = [_without_escapes(piece) if escapes else piece for piece in pieces[::2]]
        if any(char.isspace() for char in "".join(texts)):
            self._add(PARENTHESIS if texts[0].lstrip().startswith("(") else MASKED)
            self._literals.append(DYNAMIC.join(texts))
            self._add(f"{LITERAL}{len(self._literals) - 1}{END}")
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
        self._add(f"{NAME}{match['name']}{END}" if match else COMPUTED)
        self._parameters.append(match["name"] if match and match["rest"] != "}" else None)
        self.evaluates = self.evaluates or evaluates
        self.prompts = self.prompts or prompts

    def end_parameter(self) -> None:
        name, text = self._parameters.pop(), "".join(self._open.pop())
        self.note_brackets(text)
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
            self._add(f"{OUTPUT if output else SCOPE}{len(self._closed) - 1}{END}")
        else:
            self.note_brackets(text)

    def include(self, other: Reading) -> None:
        """Add the flags of a here-document that was read with this reading as its *outer* one."""
        self.evaluates = self.evaluates or other.evaluates
        self.prompts = self.prompts or other.prompts
        self._brackets = self._brackets or other.brackets

    def body(self, text: str) -> None:
        """The lines of a here-document."""
        self._bodies.append(text)

    def note_brackets(self, text: str) -> None:
        self._brackets = self._brackets or "[" in text

    @property
    def brackets(self) -> bool:
        """Whether the command holds a ``[`` that can become a part of a variable.

        The name of the test command does not count, and neither does a ``[`` that the command only prints.
        """
        if self._brackets or any(self._has_bracket(text) for text in self._closed):
            return True
        text = "".join(char for scope in self._open for char in scope)
        printed = _COMES_BACK.search(text.replace(END, "")) is None
        return any(
            self._has_bracket(command) and not (printed and _PRINTED.match(command.replace(END, "")))
            for command in _COMMAND.findall(text)
        )

    def _has_bracket(self, text: str) -> bool:
        if TEST in text or "[" in _TEST_WORD.sub("", text):
            return True
        return any("[" in self._literals[int(index)] for index in re.findall(rf"{LITERAL}([0-9]+){END}", text))

    def _texts(self) -> list[str]:
        opened = "\n".join("".join(scope) for scope in self._open)
        texts = [_BRACES.sub(f" {COMPUTED} {COMPUTED} ", text) for text in (*self._closed, opened)]
        texts = [_TEST_COMMAND.sub("[", text).replace(TEST, MASKED) for text in texts]
        for number in range(len(texts) - 1, -1, -1):
            for test in _TEST_EXPRESSION.findall(texts[number]):
                texts[number] = texts[number].replace(test, _SEPARATOR.sub(MASKED, test))
                for group in _GROUP.findall(test):
                    texts[int(group)] = f"[[ {_SEPARATOR.sub(MASKED, texts[int(group)])} ]]"
        return texts

    def code(self) -> tuple[str, str]:
        """The command and its quoted parts, read as if the quoted parts were commands.

        The second text holds the parts in single quotes and the here-documents. ``COMPUTED`` stands there for
        each expansion, and for a quoted part that starts with one.
        """
        texts = "\n".join(self._texts())
        inner = _WRITTEN_SPACE.sub("\n", "\n".join([*self._literals, *self._bodies]))
        inner = _EXPANSION.sub(COMPUTED, _QUOTES.sub("", inner))
        if _STARTS_WITH_EXPANSION.search(texts):
            inner = f"{inner}\n{COMPUTED} "
        return re.sub(rf"[{VALUE}{OUTPUT}][0-9]+{END}", DYNAMIC, _hidden(texts)).translate(_UNMASKED), inner

    def text(self) -> str:
        text = _hidden("\n".join(self._texts()))
        return re.sub(rf"[{VALUE}{OUTPUT}][0-9]+{END}|{COMPUTED}", DYNAMIC, text).replace(END, "")

    def variants(self, env: Mapping[str, str]) -> str:
        """The commands with the texts that their variables can hold, one spelling in each line.

        *env* holds the variables that the command is started with. ``COMPUTED`` stands for a text that the
        command does not show.
        """
        *closed, opened = self._texts()
        return Variables(closed, opened, self._values, self._literals, self._defaults, env).lines()
