"""Reads the code that a shell command hands to ``eval``, ``trap`` or a shell.

A value in such code stands as a mark. A value that is the whole code, or that stands where the code has a command, is
code by the choice of the author.
"""

from __future__ import annotations

import re
from itertools import product
from typing import TYPE_CHECKING

from stabilize.tasks.shell_builtins import Builtins
from stabilize.tasks.shell_held import NOTHING, OPEN, Held, edited, either, is_value, together
from stabilize.tasks.shell_names import ANY, MARK, Argument
from stabilize.tasks.shell_parts import CODE, TEXT, EndlessError, Part, UnreadableError, Word
from stabilize.tasks.shell_spelled import MOST_LISTS, PREFIX_ROUNDS
from stabilize.tasks.shell_syntax import Reader

if TYPE_CHECKING:
    from collections.abc import Sequence

_NO_PLACEHOLDER = re.compile(r"(?!)")
_LONGEST_CODE = 1_000_000
_MOST_CODES, _MOST_SEEN = 32, 3_000
_SYNTAX = re.compile(r"[\s$`()\[;=&|<>{\"'\\]")
_FROM_MKTEMP = f"./tmp.{ANY}"


class Codes(Builtins):
    def document(self, text: str) -> Word:
        return Reader(text, _NO_PLACEHOLDER, {}).document()

    def pass_arguments(self, function: str, arguments: tuple[Argument, ...]) -> None:
        """Give *arguments* to a function, or to the command itself when *function* is empty."""
        self.grow(self.pieces, f"arguments {function}", either(*(one.held for one in arguments)))
        shown = tuple(one._replace(word=(), splits=one.splits or self.is_pattern(one)) for one in arguments)
        calls = self.calls.setdefault(function, [])
        if shown not in calls and (len(calls) >= MOST_LISTS or self.round > PREFIX_ROUNDS):
            shown = (Argument(frozenset({ANY}), self.pieces.get(f"arguments {function}", NOTHING), True),)
        if shown not in calls:
            calls.append(shown)
            self.changed = True
        if len(calls) > 2 * MOST_LISTS or len(arguments) > 4 * MOST_LISTS:
            raise UnreadableError("too many calls")

    @staticmethod
    def is_pattern(one: Argument) -> bool:
        """Whether a word can become several file names or, with braces, several words."""
        return one.text is None and any(part.kind == TEXT and not part.quoted for part in one.word)

    def code(self, arguments: Sequence[Argument], *, apart: bool = False) -> Held:
        """Commands that a word holds, for this shell or with *apart* for a shell that runs apart from it."""
        texts = [one.text for one in arguments]
        if all(text is not None for text in texts) and not any(one.held.keys for one in arguments):
            return self.read(" ".join(text or "" for text in texts))
        if all(len(one.texts) < 9 and not any(ANY in text for text in one.texts) for one in arguments) and not any(
            one.held.keys for one in arguments
        ):
            return either(
                *(self.read(" ".join(chosen)) for chosen in product(*(sorted(one.texts) for one in arguments)))
            )
        parts = [part for one in arguments for part in (*one.word, Part(TEXT, " "))]
        if not any(part.kind == TEXT and part.text.strip() for part in parts):
            held = together(*(one.held for one in arguments))
            output = OPEN
            if not is_value(held):
                self.expose(held)
                output = self.run_unknown(held, apart=apart)
            self.mark("loaded own" if self.seen else "loaded")
            return either(output, self.run_texts(held), edited(held))
        codes, mixed = self.templates(parts)
        if mixed:
            raise UnreadableError("code in parts")
        return either(*(self.read(code, apart=apart) for code in codes))

    def run_unknown(self, held: Held, *, apart: bool) -> Held:
        """Commands that *held* can be. They can use what their shell has: variables, arguments, input and files."""
        given = either(self.variable("@"), self.pieces.get("own name", NOTHING), self.input, self.kept(apart=apart))
        if not apart:
            self.expose(held)
        if given.keys:
            self.expose(given._replace(joined=False, built=False))
        self.mark("loaded")
        return either(edited(given), OPEN) if apart else self.anything()

    def templates(self, parts: Sequence[Part]) -> tuple[list[str], bool]:
        """The texts of *parts*, with a mark for each part that is not a text.

        A part that is a mark can also be one of several texts. Each text with shell syntax gives one more result. The
        second result says that some syntax stands in a text that is not known as a whole, or that there are too many.
        """
        found, mixed = [""], False
        for part in parts:
            if part.kind == TEXT:
                options = [part.text]
            elif part.kind == CODE:
                options = [f"\ue000{self.codes.index(part)}\ue001"]
            else:
                texts = self.spell_part(part)
                held = self.held((part,))
                known = sorted(text for text in texts if ANY not in text)
                if len(texts) == 1 and not held.keys and known:
                    options = known
                else:
                    open_texts = {text for text in texts if ANY in text}
                    is_known = open_texts <= {_FROM_MKTEMP} and (not open_texts or "TMPDIR" not in self.variables)
                    options = [self.marked(part, held, is_known), *(text for text in known if _SYNTAX.search(text))]
                    mixed = mixed or any(ANY in text and _SYNTAX.search(text) for text in texts)
                    mixed = mixed or (len(known) < len(texts) and bool(held.keys) and not is_value(held))
            if len(found) * len(options) > _MOST_CODES:
                options, mixed = options[:1], True
            found = [text + option for text in found for option in options]
            if len(found[-1]) > _LONGEST_CODE:
                raise EndlessError("code that is too long")
        self.step(sum(map(len, found)))
        return found, mixed

    def marked(self, part: Part, held: Held, is_known: bool) -> str:
        at = self.names.setdefault(repr(part), len(self.codes))
        name = f"code {at}"
        self.grow(self.pieces, name, held)
        if not is_known and f"open {name}" not in self.marks:
            self.mark(f"open {name}")
            self.searched = 0
        if at == len(self.codes):
            self.codes.append(Part(CODE, name, True))
        return f"\ue000{at}\ue001"

    def read(self, text: str, *, apart: bool = False) -> Held:
        """Run *text* as commands. A part of it that the command does not show can hold more commands."""
        if self.level > 12:
            raise UnreadableError("code in code")
        self.step(len(text))
        small = self.sh or "echo reads codes" in self.marks
        script = self.scripts.get(f"{small} {text}")
        if script is None:
            script = Reader(text, _NO_PLACEHOLDER, {}, foreign=self.foreign, small=small, others=self.codes).whole()
            self.scripts[f"{small} {text}"] = script
        names = [f"code {at}" for at in MARK.findall(text) if f"open code {at}" in self.marks]
        for name in names:
            self.run_unknown(self.pieces.get(name, OPEN), apart=apart)
        level, certain = self.level, self.certain
        self.level, self.certain = level + 1, set()
        try:
            output, _ = self.run(script, self.input)
        finally:
            self.level, self.certain = level, certain
        return either(output, *(self.run_unknown(self.pieces.get(name, OPEN), apart=apart) for name in names))

    def remember(self, word: Word) -> None:
        """Keep the text of *word*, which can be code when the command writes it into a file or a pipe."""
        if any(part.kind == TEXT and re.search(r"[\s$`(\[;=]", part.text) for part in word):
            for text in self.templates(word)[0]:
                if text not in self.seen:
                    self.seen[text] = None
                    self.changed = True
            if len(self.seen) > _MOST_SEEN:
                raise EndlessError("too many texts")
