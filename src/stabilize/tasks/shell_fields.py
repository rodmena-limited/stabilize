"""The words that a shell makes of the words of a command: it splits unquoted expansions and puts in lists."""

from __future__ import annotations

import re
from itertools import product
from math import prod
from typing import TYPE_CHECKING

from stabilize.tasks.shell_held import ALL_NAMES, NOTHING, Held, edited, either, together
from stabilize.tasks.shell_names import ANY, Argument
from stabilize.tasks.shell_parts import TEXT, VARIABLE, Part, Word, constant
from stabilize.tasks.shell_spelled import MOST_LISTS, SHOWN, WILDCARD, makes_words
from stabilize.tasks.shell_texts import Texts

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence


class Fields(Texts):
    def remember(self, word: Word) -> None:
        raise NotImplementedError

    def arguments(self, words: Sequence[Word]) -> list[tuple[Argument, ...]]:
        """The lists of words that *words* can become."""
        choices = [self.choices(word) for word in words]
        if prod(map(len, choices)) > MOST_LISTS:
            choices = [one if len(one) == 1 else [(self.any_of(one),)] for one in choices]
        return [tuple(item for one in chosen for item in one) for chosen in product(*choices)]

    @staticmethod
    def any_of(lists: Sequence[tuple[Argument, ...]]) -> Argument:
        """One word that stands for all of *lists*."""
        items = [item for one in lists for item in one]
        texts = frozenset({ANY, *(text for item in items for text in item.texts)})
        return Argument(texts, either(*(item.held for item in items)), True)

    def choices(self, word: Word) -> list[tuple[Argument, ...]]:
        """The lists of words that *word* can become: one word, or the words of a list or of a function."""
        part = word[0]
        if len(word) == 1 and part.kind == VARIABLE and part.operator in ("", ":"):
            lists = self.listed(part, word)
            if lists is not None and part.quoted and "*" in (part.text, constant(part.key or ())):
                return [(self.joined(one),) for one in lists]
            if lists is not None:
                return lists if part.quoted else [made for one in lists for made in self.split_again(one)]
        self.remember(word)
        return self.fields(word)

    def listed(self, part: Part, word: Word) -> list[tuple[Argument, ...]] | None:
        """The words of ``$@`` or of a list, or None when *part* is another variable."""
        is_all = part.key is not None and constant(part.key) in ("@", "*")
        held = self.held(word)
        if part.key is None and part.text in ("@", "*"):
            calls = self.calls.get(self.function, [()])
            skipped = (constant(part.word) or "").strip()
            own = (Argument(frozenset({ANY}), self.positional("0"), True),)
            if self.shifts() or (part.operator and not skipped.isdigit()):
                more = [(*own, *call) for call in calls] if part.operator else []
                return [*more, *(call[at:] for call in calls for at in range(len(call) + 1))] or [()]
            first = int(skipped) if part.operator else 1
            return [call[first - 1 :] if first else (*own, *call) for call in calls] or [()]
        lists = self.lists.get(self.references.get(part.text, part.text))
        if is_all and lists and not part.operator:
            return [one for known in lists.values() for one in known]
        return [(Argument(frozenset({ANY}), held, True, word),)] if is_all else None

    def joined(self, arguments: Sequence[Argument]) -> Argument:
        """The word ``"$*"``, in which *arguments* stand side by side."""
        if len(arguments) == 1:
            return arguments[0]
        texts = [one.text for one in arguments]
        is_known = None not in texts and not self.separators()
        text = " ".join(one or "" for one in texts) if is_known else ANY
        return Argument(frozenset({text}), edited(together(*(one.held for one in arguments))), not is_known)

    def split_again(self, arguments: Sequence[Argument]) -> list[tuple[Argument, ...]]:
        """The words that a shell makes of *arguments* when their variable has no quotes."""
        found = [self.words_of(one.texts, one.held, one.word) for one in arguments]
        count = prod(map(len, found))
        if count > MOST_LISTS or (count > 1 and len(found) > 4):
            found = [one if len(one) == 1 else [(self.any_of(one),)] for one in found]
        return [tuple(item for one in chosen for item in one) for chosen in product(*found)]

    def fields(self, word: Word) -> list[tuple[Argument, ...]]:
        """The words that a shell makes of *word*, one list for each number of words."""
        held = self.held(word, splits=True)
        if all(one.kind == TEXT or one.quoted for one in word):
            return [(Argument(self.spell(word), held, makes_words(word), word),)]
        return self.words_of(self.spell(word, masked=True), held, word)

    def words_of(self, texts: Iterable[str], held: Held, word: Word) -> list[tuple[Argument, ...]]:
        single, found = set(), []
        for text in sorted(texts):
            words = self.split(text)
            words = [ANY if one != "[" and WILDCARD.search(one) else one.translate(SHOWN) for one in words]
            if any(ANY in one for one in words):
                held = either(
                    held, self.file_names(), Held(open=True, names=ALL_NAMES) if WILDCARD.search(text) else NOTHING
                )
            if len(words) == 1:
                single.add(words[0])
            else:
                found.append(words)
        lists = [tuple(Argument(frozenset({one}), held, ANY in one, word) for one in words) for words in found]
        if single:
            lists.append((Argument(frozenset(single), held, any(ANY in one for one in single), word),))
        return lists

    def split(self, text: str) -> list[str]:
        """The words that a shell makes of *text* without quotes."""
        signs = "".join(self.separators())
        if ANY in signs or not set(signs).isdisjoint(text) or (signs and re.search(r"\s", text)):
            return [ANY]
        return [one for one in re.split(r"[ \t\n]+", text) if one]
