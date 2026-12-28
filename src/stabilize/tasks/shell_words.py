"""The words of a shell command without their quotes, and what its variables can hold.

``Reading`` collects a command the way the shell sees it once the quotes are gone. ``text`` gives it with a mark
for each expansion. ``variants`` replaces the expansions by the texts that the command itself assigns to its
variables, so that ``c=let; $c x`` also reads as ``let x``.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_escapes import without_escapes
from stabilize.tasks.shell_reach import Dangers, Evaluated, Reach
from stabilize.tasks.shell_variables import (
    COMPUTED,
    DERIVED,
    DOCUMENT,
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
    from collections.abc import Mapping, Sequence

_SYNTAX = frozenset(" \t\n;&|()<>[]{}#!")

_PARAMETER = re.compile(r"\$\{(?P<name>[A-Za-z_]\w*|[0-9]|[@*])(?:\[[^\]]*\])?(?P<rest>\}|:?[-=+])")
_REFERENCE = re.compile(rf"[{LITERAL}{SCOPE}{DERIVED}{DOCUMENT}][0-9]+{END}")
_LENGTH = re.compile(r"#(?:\w+|[@*])(?:\[[@*]\])?")
_DIGITS_LEFT = re.compile(r"(?:\w+|[@*])//\[[!^](?:0-9|\[:digit:\])[.,-]?\]/")
_LISTED = re.compile(r"!\w+(?:\[[@*]\]|[@*])")
_SLICED = re.compile(rf"\A#?(?:\w+|[@*])(?=[\[{TEST}:])")
_COMMAND = re.compile(r"[^;&|\n]+")
_TEST_COMMAND = re.compile(rf"(?<![^\s;&|({{!{END}]){TEST}(?={END}*(?:[\s;&|)]|\Z))")
_TEST_EXPRESSION = re.compile(
    r"(?:^|[;&|({!]|(?<![\w-])(?:if|elif|while|until|then|do|else|time))[ \t]*(\[\[\s(?:(?!\s\]\])[\s\S])*\s\]\])",
    re.MULTILINE,
)
_SEPARATOR = re.compile(r"[;&|\n]")
_ELEMENT = re.compile(rf"((?:(?<=[\s;&|({{}}=])|\A){END}*\w[\w{END}]*){TEST}")
_KEPT_ELEMENT = "\ue00f"
_GROUP = re.compile(rf"{SCOPE}([0-9]+){END}")
_BRACES = re.compile(r"[^\s;&|()<>]*\{[^\s{}]*(?:,|\.\.)[^\s{}]*\}[^\s;&|()<>]*")
_UNMASKED = str.maketrans({END: None, MASKED: " ", PARENTHESIS: "(", TEST: "["})
_STARTS_WITH_EXPANSION = re.compile(f"{END}{END}{DYNAMIC}")
_WRITTEN_SPACE = re.compile(r"\\+[ntrvf]")
_QUOTES = re.compile(r"\\+\n?|['\"]")
_EXPANSION = re.compile(r"\$(?:\w+|[@*#?!$-]|\{[^}]*\}|\([^()]*\))")
_READABLE = re.compile(r"[\w\[-]")
_TEST_WORD = re.compile(
    r"((?:^|[;&|({!]|(?<![\w-])(?:if|elif|while|until|then|do|else|time|command|builtin)(?=\s))[ \t]*)\[\[?(?=\s|\Z)",
    re.MULTILINE,
)
_PRINTED = re.compile(
    r"\s*(?:(?:then|do|else|if|while|!|\{)\s+)*"
    rf"(?:echo|:|jq|e?grep|printf(?=\s+[^-\s{{{DYNAMIC}{COMPUTED}{NAME}{VALUE}{OUTPUT}]))\s"
)
_ESCAPE_BEGINS = re.compile(r"\\(?:[0-7xuU\\]|\Z)")
_COMES_BACK = re.compile(
    r"(?<!\|)\|(?!\|)|>(?!\s*(?:&\s*[0-9-]|/dev/null(?![\w/])))|\w\s*\(|\b(?:function|exec|coproc|alias)\b"
)


def _hidden(texts: str) -> str:
    """*texts* with a mark for each variable, and without the references to other texts."""
    return VARIABLE.sub(DYNAMIC, _REFERENCE.sub("", texts))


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
        self.given: list[str] = outer.given if outer else []
        self._derived: list[str] = outer._derived if outer else []
        self.evaluated: list[Evaluated] = outer.evaluated if outer else []
        self.single_quoted: list[str] = outer.single_quoted if outer else []
        self._documents: list[str] = outer._documents if outer else []
        self._variables = Variables((), "", (), (), (), {})
        self._defaults: list[tuple[str, str]] = outer._defaults if outer else []
        self._parameters: list[tuple[str | None, int, bool]] = []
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
        self.given.append(text)
        self._add(f"{VALUE}{len(self._values) - 1}{END}")

    def literal(self, text: str, placeholder: re.Pattern[str], values: Mapping[str, str], *, escapes: bool) -> None:
        """A text between single quotes, or between ``$'`` and ``'`` with *escapes*."""
        self.boundary()
        pieces = placeholder.split(text)
        texts = [PRIVATE.sub(MASKED, without_escapes(piece)) if escapes else piece for piece in pieces[::2]]
        self.single_quoted.append(DYNAMIC.join(texts))
        is_element = self._names_element("".join(texts))
        if is_element:
            self._bodies.append(DYNAMIC.join(texts))
        elif any(char.isspace() for char in "".join(texts)):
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

    def _names_element(self, text: str) -> bool:
        """Whether the quoted *text* is a name with a subscript, or the subscript of the name in front of it."""
        before = "".join(self._open[-1][-8:]).rstrip(END)[-1:]
        return re.match(r"\w*\[" if before.isidentifier() or before.isdigit() else r"[A-Za-z_]\w*\[", text) is not None

    def parameter(self, text: str, *, evaluates: bool, prompts: bool) -> None:
        """The start of ``${...}``, which *text* begins with."""
        match = _PARAMETER.match(text)
        self._derived.append("")
        self._add(f"{NAME}{match['name']}{END}" if match else f"{COMPUTED}{DERIVED}{len(self._derived) - 1}{END}")
        name = match["name"] if match and match["rest"] != "}" else None
        self._parameters.append((name, len(self._derived) - 1, evaluates))
        self.evaluates = self.evaluates or evaluates
        self.prompts = self.prompts or prompts

    def end_parameter(self) -> None:
        (name, index, evaluates), text = self._parameters.pop(), "".join(self._open.pop())
        self.note_brackets(text)
        self._derived[index] = "" if _LENGTH.fullmatch(text) or _DIGITS_LEFT.fullmatch(text) else text
        if evaluates and _LISTED.fullmatch(text) is None:
            self.evaluated.append(Evaluated(_SLICED.sub("", text), True))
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
            self.evaluated.append(Evaluated(text, True))

    def here_document(self) -> int:
        """The place of a here-document, whose lines come later. The result is its number."""
        self._documents.append("")
        self._add(f"{DOCUMENT}{len(self._documents) - 1}{END}")
        return len(self._documents) - 1

    def include(self, other: Reading, number: int) -> None:
        """Add the here-document *number*, which was read with this reading as its *outer* one."""
        self.evaluates = self.evaluates or other.evaluates
        self.prompts = self.prompts or other.prompts
        self._brackets = self._brackets or other.brackets
        self._documents[number] = "".join(char for scope in other._open for char in scope)

    def body(self, text: str) -> None:
        """The lines of a here-document."""
        self._bodies.append(text)

    def document(self, pieces: Sequence[str], values: Mapping[str, str], number: int) -> None:
        """The here-document *number* that is taken as it is. Each second one of its *pieces* names a value."""
        for index, piece in enumerate(pieces):
            if index % 2:
                self.given.append(values[piece])
                self._values.append(DYNAMIC)
                self._documents[number] += f"{VALUE}{len(self._values) - 1}{END}"
            else:
                self._documents[number] += re.sub(r"[$`]", DYNAMIC, PRIVATE.sub(MASKED, piece))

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
        if TEST in text or "[" in _TEST_WORD.sub(r"\1", text):
            return True
        return any("[" in self._literals[int(index)] for index in re.findall(rf"{LITERAL}([0-9]+){END}", text))

    def _texts(self) -> list[str]:
        opened = "\n".join("".join(scope) for scope in self._open)
        texts = [_BRACES.sub(f" {COMPUTED} {COMPUTED} ", text) for text in (*self._closed, opened)]
        texts = [_ELEMENT.sub(rf"\1{_KEPT_ELEMENT}", _TEST_COMMAND.sub("[", text)) for text in texts]
        texts = [text.replace(TEST, MASKED).replace(_KEPT_ELEMENT, TEST) for text in texts]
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
        self._variables = Variables(closed, opened, self._values, self._literals, self._defaults, env)
        return self._variables.lines()

    @property
    def commands(self) -> Mapping[str, Sequence[str]]:
        """Each command as it was read, with the spellings that ``variants`` has found for it."""
        return self._variables.segments

    @property
    def quoted_code(self) -> Sequence[str]:
        """The texts in quotes and the here-documents, which can be code for a shell."""
        return [*self._literals, *self._bodies]

    def holds_value(self, evaluated: Sequence[Evaluated], dangers: Dangers, *, bracket: bool) -> bool:
        """Whether a value can bring a command into *evaluated*, or into the arithmetic of the command.

        *bracket* says that the command shows a ``[``.
        """
        words = [*self.evaluated, *evaluated]
        if any(dangers.commands) and self._reach(dangers.commands).holds_value(words, bracket=dangers.opens):
            return True
        return self._completes(words, dangers, bracket=bracket or dangers.opens)

    def expands_value(self, evaluated: Sequence[Evaluated], dangers: Dangers) -> bool:
        """Whether a value can bring a command into *evaluated*, which a shell expands without any ``[``."""
        if any(dangers.commands) and self._reach(dangers.commands).holds_value(evaluated, bracket=True):
            return True
        return self._completes(evaluated, dangers, bracket=True)

    def _completes(self, words: Sequence[Evaluated], dangers: Dangers, *, bracket: bool) -> bool:
        if any(dangers.rests) and self._reach(dangers.rests).completes_command(words, bracket=bracket):
            return True
        parts = dangers.parts
        return any(parts) and self._reach(parts).completes_command(words, bracket=bracket, inserted=True)

    def _reach(self, marked: Sequence[bool]) -> Reach:
        return Reach(self._variables, marked, self._derived, self._documents, self._joins())

    def _joins(self) -> tuple[bool, bool]:
        """Whether two values side by side can make a ``[``, and whether they can make a ``$``."""
        if len(self.given) < 2:
            return False, False
        escapes = any(_ESCAPE_BEGINS.search(value) or ("\\" in value and any(self._derived)) for value in self.given)
        return escapes, escapes or any("$" in value for value in self.given)
