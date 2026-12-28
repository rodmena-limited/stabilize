"""Finds the output that can bring back a value which a shell command has stored in a file or exported.

A command can write a value to a file and read it later through another program. ``Channels`` compares the names
that both parts mention: files, variables and other words of the command.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_variables import DERIVED, DOCUMENT, LITERAL, OUTPUT, PRIVATE, SCOPE, TOKEN

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from stabilize.tasks.shell_variables import Variables

_UNIT = re.compile(r"&&|\|\||[;\n]|(?<![<>&])&(?![>&\d])")
_PART = re.compile(r"\|&?")
_STARTS = re.compile(r"\A(?:\s|[{!(]|(?:then|do|else|if|elif|while|until|time)(?![\w-]))+")
_PROGRAM = re.compile(r"\A[^\s=<>]+(?=\s|\Z)")
_WORD = re.compile(r"[^\s;&|()<>=:,\"'{}\[\]$`\\]+")
_NAME = re.compile(r"[A-Za-z_]\w*")
_WILD = re.compile(r"[*?]")
_LISTS = re.compile(
    r"(?:\A|[\s|(;&])(?:ls|find|env|printenv|set|declare|typeset|export|compgen|history|fc|ps|lsof|pwd|dirs|type|trap|alias|jobs)(?=\s|\Z)"
    r"|<&|/dev/(?!null)|/proc/|[^\s]*[*?]"
)
_WRITES = re.compile(r">")
_BLOCK_END = re.compile(r"\A\s*(?:\}|exec|done|fi|esac)(?![\w-])")


class Channels:
    """The values that a command keeps outside its variables.

    *carries* says whether a part of the command has a value in it. *derived* holds the insides of parameters and
    *documents* the here-documents.
    """

    def __init__(
        self, variables: Variables, derived: Sequence[str], documents: Sequence[str], carries: Callable[[str], bool]
    ) -> None:
        self._variables = variables
        self._derived = derived
        self._documents = documents
        units = [unit for text in variables.texts for unit in _UNIT.split(text) if unit.strip()]
        kept = [self._mentions(unit) for unit in units]
        holding = [carries(unit) for unit in units]
        any_value = any(holding)
        self._everywhere = False
        self._stored: set[str] = set()
        for unit, words, holds in zip(units, kept, holding, strict=True):
            if holds or (any_value and _WRITES.search(unit) and _BLOCK_END.match(unit)):
                self._stored |= words
        self._keeps = any_value
        self._everywhere = any(_WILD.search(word) for word in self._stored)
        for _ in units:
            shared = [words for words in kept if words & self._stored and not words <= self._stored]
            if not shared:
                break
            self._stored.update(*shared)

    def returns_value(self, output: str) -> bool:
        """Whether the program *output* can print a value that the command has stored."""
        if not self._keeps:
            return False
        shown = PRIVATE.sub(" ", output)
        return self._everywhere or _LISTS.search(shown) is not None or bool(self._mentions(output) & self._stored)

    def _mentions(self, text: str) -> frozenset[str]:
        """The words of *text* and of the variables in it, without its programs and options."""
        words: set[str] = set()
        assigned: set[str] = set()
        pending, seen = [text], {text}
        while pending:
            part = pending.pop()
            for piece in _PART.split(part):
                shown = PRIVATE.sub(" ", TOKEN.sub(lambda match: f" {match['name'] or ''} ", piece))
                shown = _PROGRAM.sub("", _STARTS.sub("", shown))
                found = {word.rstrip("/").rsplit("/", 1)[-1] for word in _WORD.findall(shown)}
                words |= {word for word in found if word.strip("._-") and not word.isdigit() and word[0] != "-"}
            more: list[str] = []
            for match in TOKEN.finditer(part):
                kind, index = match["kind"], int(match["index"] or 0)
                if kind in (SCOPE, OUTPUT):
                    more.append(self._variables.closed[index])
                elif kind == LITERAL:
                    more.append(self._variables.literals[index])
                elif kind == DERIVED:
                    more.append(self._derived[index])
                    words.update(_NAME.findall(TOKEN.sub(" ", self._derived[index])))
                elif kind == DOCUMENT:
                    more.append(self._documents[index])
                elif match["name"]:
                    name, held = match["name"], self._variables.holds.get(match["name"], ())
                    words |= {name} if name.isidentifier() and part in assigned else set()
                    texts = [text for text in held if OUTPUT not in text or not name.isidentifier()]
                    assigned.update(texts)
                    more += texts
            pending += [one for one in more if one not in seen]
            seen.update(more)
        return frozenset(words)
