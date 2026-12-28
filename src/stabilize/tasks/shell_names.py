"""The words of a shell command, with marks for the parts that the command does not show."""

from __future__ import annotations

import functools
import re
from typing import TYPE_CHECKING, NamedTuple

from stabilize.tasks.shell_held import NOTHING, Held, of_text
from stabilize.tasks.shell_parts import TEXT, Part, UnreadableError, Word

if TYPE_CHECKING:
    from collections.abc import Sequence

ANY = "\ue010"
NUMBER = "\ue011"
LOADED = "\ue012"
MARK = re.compile("\ue000([0-9]+)\ue001")
_MARKED = re.compile(f"[{ANY}{NUMBER}]")


class Argument(NamedTuple):
    """A word of a command: the texts that it can be, what it holds, and whether a shell can split it."""

    texts: frozenset[str]
    held: Held = NOTHING
    splits: bool = False
    word: Word = ()

    @property
    def text(self) -> str | None:
        """The word, if there is only one text that it can be."""
        (one, *more) = self.texts
        return None if more or ANY in one or NUMBER in one else one


def argument(text: str) -> Argument:
    return Argument(frozenset({text}), of_text(text), False, (Part(TEXT, text, True),))


def is_known(text: str) -> bool:
    return _MARKED.search(text) is None


@functools.lru_cache(maxsize=4096)
def can_be(text: str, word: str) -> bool:
    """Whether *text*, in which some parts are not known, can be *word*."""
    if is_known(text):
        return text == word
    parts = [".*" if part == ANY else "-?[0-9]*" if part == NUMBER else re.escape(part) for part in text]
    return re.fullmatch("".join(parts), word, re.DOTALL) is not None


def can_be_file(text: str, written: str) -> bool:
    """Whether two paths can name one file. Only their last parts count, because the command can change directories."""
    one, other = (path.rstrip("/").rpartition("/")[2] for path in (text, written))
    if is_known(one):
        return can_be(other, one)
    return can_be(one, other) if is_known(other) else _begins_alike(one, other)


def reaches(text: str, directory: str) -> bool:
    """Whether the path *text* can be *directory*, or can lead into it or to a directory above it."""
    known = _MARKED.split(text)[0]
    if known != text:
        return directory.startswith(known) or known.startswith(f"{directory}/")
    path = f"{text.rstrip('/')}/"
    return ".." in text or path.startswith(f"{directory}/") or (text[:1] == "/" and directory.startswith(path))


def _begins_alike(one: str, other: str) -> bool:
    before, after = (_MARKED.split(text)[0] for text in (one, other))
    return before.startswith(after) or after.startswith(before)


def builtin_options(
    arguments: Sequence[Argument], flags: str, with_word: str = ""
) -> tuple[dict[str, Argument | None], int]:
    """The options in front of the other words, each with its word, and the number of these arguments."""
    found: dict[str, Argument | None] = {}
    at = 0
    while at < len(arguments):
        text = arguments[at].text
        if text is None and any(ANY in one or one.startswith("-") for one in arguments[at].texts):
            raise UnreadableError("an option that is not known")
        if text is None or not re.match(r"-[^-]", text):
            return found, at + (text == "--")
        at += 1
        for number, letter in enumerate(text[1:], 2):
            if letter in with_word:
                rest = text[number:]
                found[letter] = Argument(frozenset({rest}), arguments[at - 1].held) if rest else None
                if not rest and at < len(arguments):
                    found[letter] = arguments[at]
                    at += 1
                break
            if letter not in flags:
                raise UnreadableError("an option that is not known")
            found[letter] = None
    return found, at
