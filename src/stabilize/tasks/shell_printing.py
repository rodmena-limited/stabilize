"""What the builtins of a shell print: the texts that ``echo`` and ``printf`` get, and the variables of the shell."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_escapes import decoded_once
from stabilize.tasks.shell_held import (
    ALL_NAMES,
    ANY_SIGN,
    DIGIT,
    NOTHING,
    OPEN,
    Held,
    decoded,
    edited,
    either,
    of_text,
    repeated,
    together,
)
from stabilize.tasks.shell_names import ANY, Argument
from stabilize.tasks.shell_outputs import NOT_NUMBERS
from stabilize.tasks.shell_parts import TEXT, Part
from stabilize.tasks.shell_programs import Programs

if TYPE_CHECKING:
    from collections.abc import Sequence

_DIRECTIVE = re.compile(r"%(?P<form>[-+ #0'*\d.]*)(?:\([^)]*\))?(?P<kind>[A-Za-z%])")
_KNOWN_KINDS = frozenset("sbcdiouxXeEfFgGaA%")
_QUIET_LETTERS = frozenset("aAgiIlnrtux-")


def names_target(text: str) -> bool:
    """Whether the first word of ``printf`` can be ``-v`` with the name of a variable."""
    tail = text.rpartition(ANY)[2]
    return text.startswith(("-", ANY)) and (re.fullmatch(r"[-\w]*", tail) is not None or tail.endswith("]"))


class Printing(Programs):
    def printed_variables(self, arguments: Sequence[Argument] = ()) -> Held:
        """What a declaration prints. It shows variables unless one of its words is a name and no option lists them."""
        texts = [text for one in arguments for text in one.texts]
        options = [text for text in texts if text.startswith(("-", "+"))]
        is_quiet = any(all(text and text[0] not in "-+" + ANY for text in one.texts) for one in arguments)
        return (
            NOTHING if is_quiet and _QUIET_LETTERS.issuperset("".join(one[1:] for one in options)) else self.anything()
        )

    def echo(self, arguments: Sequence[Argument], given: Held) -> Held:
        reads_codes = self.sh or self.foreign or "echo reads codes" in self.marks
        at = 0
        for one in arguments:
            if not any(re.fullmatch("-[neE]+", text) or text.startswith(("-" + ANY, ANY)) for text in one.texts):
                break
            reads_codes = reads_codes or any("e" in text or ANY in text for text in one.texts)
            at += one.text is not None
            if one.text is None:
                break
        held = together(*(one.held for one in arguments[at:]))
        texts = [one.text for one in arguments[at:]]
        if len(texts) > 1 and None not in texts and not held.keys:
            self.remember((Part(TEXT, " ".join(text or "" for text in texts), True),))
        return self.with_codes(held, arguments[at:]) if reads_codes else held

    def with_codes(self, held: Held, arguments: Sequence[Argument]) -> Held:
        """What is printed when codes in *arguments* are read. A number that the command counts can complete a code."""
        if "\\" in held.signs and not held.keys and any(one.text is None for one in arguments):
            return self.anything()._replace(hidden=True)
        return decoded(held)

    def printf(self, arguments: Sequence[Argument], given: Held) -> Held:
        everything = together(*(one.held for one in arguments))
        targets: list[Argument] = []
        while arguments and any(ANY in text or text.startswith("-") for text in arguments[0].texts):
            first, text = arguments[0], arguments[0].text
            if text is None or (text.startswith("-v") and first.held.keys):
                if any(names_target(text) for text in first.texts):
                    self.expose(everything)
                break
            if not text.startswith("-v"):
                arguments = arguments[text == "--" :]
                break
            targets += [Argument(frozenset({text[2:]}), first.held)] if text != "-v" else arguments[1:2]
            arguments = arguments[1 + (text == "-v") :]
        held = self.formatted(arguments)
        texts = {arguments[0].text} if len(arguments) == 1 and arguments[0].text else {ANY}
        shown = frozenset(text if text and "%" not in text and "\\" not in text else ANY for text in texts)
        for target in targets:
            for name in self.expose_name(target, held):
                self.assign(name, held, shown)
        return NOTHING if targets else held

    def formatted(self, arguments: Sequence[Argument]) -> Held:
        """What ``printf`` prints for a format and its words."""
        if not arguments:
            return NOTHING
        form, words = arguments[0].text, [one.held for one in arguments[1:]]
        if form is None or arguments[0].held.keys:
            return self.with_codes(edited(together(*(one.held for one in arguments))), arguments)
        kinds = [match["kind"] for match in _DIRECTIVE.finditer(form)]
        many = bool(kinds) and len(words) > len(kinds)
        plain = _DIRECTIVE.sub("%", form) * (1 + many)
        rests = decoded_once(plain) or [plain]
        joins = any(re.search(r"%[\w%]|\w%", rest) for rest in rests)
        around = either(*map(of_text, rests))
        around = around._replace(signs=around.signs - {"%"} if "%" not in kinds else around.signs)
        if "T" in kinds:
            around = Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)
        elif set(kinds) & set("xXeEgGaA"):
            around = either(around, OPEN)
        elif set(kinds) & set("fF"):
            around = either(around, Held(names=NOT_NUMBERS))
        around = repeated(around) if joins else around
        if set(kinds) <= set("diouxXeEfFgGaA%"):
            return around._replace(signs=around.signs | {DIGIT}) if around != NOTHING else NOTHING
        held = together(*words, *(words if len(kinds) > max(len(words), 1) else ()))
        if sum(bool(one.names) for one in words) > 1:
            held = held._replace(names=ALL_NAMES, made=True)
        if joins and held.names:
            held = held._replace(names=ALL_NAMES)
        if "b" in kinds:
            held = self.with_codes(held, arguments[1:])
        if any(re.search(r"[.*]", match["form"]) for match in _DIRECTIVE.finditer(form)) or not set(kinds) <= set(
            "sbd%"
        ):
            held = edited(held)
        if not {"q", "Q"}.isdisjoint(kinds) and held.keys:
            held = held._replace(signs=ANY_SIGN)
        if not _KNOWN_KINDS.issuperset(kinds):
            held = either(held, OPEN)
        names = ALL_NAMES if held.names and around.names else held.names | around.names
        return either(held, around)._replace(names=names)
