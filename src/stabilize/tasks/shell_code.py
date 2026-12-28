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
from stabilize.tasks.shell_names import ANY, Argument
from stabilize.tasks.shell_parts import CODE, TEXT, EndlessError, Part, UnreadableError, Word
from stabilize.tasks.shell_spelled import MOST_LISTS, PREFIX_ROUNDS
from stabilize.tasks.shell_syntax import Reader

if TYPE_CHECKING:
    from collections.abc import Sequence

_NO_PLACEHOLDER = re.compile(r"(?!)")
_LONGEST_CODE = 1_000_000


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

    def code(self, arguments: Sequence[Argument]) -> Held:
        """Commands that a word holds. Parts of the word that come from elsewhere stay as they are."""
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
            if not is_value(held):
                self.expose(held)
            self.mark("loaded own" if self.seen else "loaded")
            return either(OPEN, self.run_texts(held), edited(held))
        return self.read(self.template(parts))

    def template(self, parts: Sequence[Part]) -> str:
        """The text of *parts*, with a mark for each part that is not a text."""
        text = ""
        for part in parts:
            if part.kind == TEXT:
                text += part.text
                continue
            if part.kind == CODE:
                text += f"\ue000{self.codes.index(part)}\ue001"
                continue
            texts = self.spell_part(part)
            held = self.held((part,))
            if len(texts) == 1 and not held.keys and ANY not in (only := next(iter(texts))):
                text += only
                if len(text) > _LONGEST_CODE:
                    raise EndlessError("code that is too long")
                continue
            at = self.names.setdefault(repr(part), len(self.codes))
            name = f"code {at}"
            self.grow(self.pieces, name, held)
            if at == len(self.codes):
                self.codes.append(Part(CODE, name, True))
            text += f"\ue000{at}\ue001"
        self.step(len(text))
        return text

    def read(self, text: str) -> Held:
        """Run *text* as commands."""
        if self.level > 12:
            raise UnreadableError("code in code")
        self.step(len(text))
        small = self.sh or "echo reads codes" in self.marks
        script = self.scripts.get(f"{small} {text}")
        if script is None:
            script = Reader(text, _NO_PLACEHOLDER, {}, foreign=self.foreign, small=small, others=self.codes).whole()
            self.scripts[f"{small} {text}"] = script
        level, certain = self.level, self.certain
        self.level, self.certain = level + 1, set()
        try:
            output, _ = self.run(script, self.input)
        finally:
            self.level, self.certain = level, certain
        return output

    def remember(self, word: Word) -> None:
        """Keep the text of *word*, which can be code when the command writes it into a file or a pipe."""
        if any(part.kind == TEXT and re.search(r"[\s$`(\[;=]", part.text) for part in word):
            text = self.template(word)
            if text not in self.seen:
                self.seen[text] = None
                self.changed = True
