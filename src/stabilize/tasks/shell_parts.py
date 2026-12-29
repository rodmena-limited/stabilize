"""The pieces that a shell command consists of: words, expansions, commands and pipelines."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import NamedTuple

TEXT, VALUE, CODE, VARIABLE, ARITHMETIC, COMMAND, PROCESS, LIST = (
    "text", "value", "code", "variable", "arithmetic", "command", "process", "list",
)  # fmt: skip


class UnreadableError(Exception):
    """The command has a form that the reader does not take."""


class EndlessError(UnreadableError):
    """Following the texts of the command takes too many steps."""


class Part(NamedTuple):
    """A piece of a word: a text, a value, code from elsewhere, or an expansion.

    *text* is the text itself, the key of a value or the name of a variable. *word* and *other* are the operands of
    an expansion, *key* its subscript, and *items* the words of a list.
    """

    kind: str
    text: str = ""
    quoted: bool = False
    operator: str = ""
    word: tuple[Part, ...] = ()
    other: tuple[Part, ...] = ()
    key: tuple[Part, ...] | None = None
    script: Script = ()
    items: tuple[tuple[Part, ...], ...] = ()


Word = tuple[Part, ...]


@dataclass
class Redirect:
    descriptor: str
    operator: str
    word: Word


class Assignment(NamedTuple):
    name: str
    key: Word | None
    more: bool
    word: Word


@dataclass
class Command:
    """A command. *kind* is ``simple``, ``function`` or the word that a compound command begins with."""

    kind: str
    start: int
    words: list[Word] = field(default_factory=list)
    assignments: list[Assignment] = field(default_factory=list)
    redirects: list[Redirect] = field(default_factory=list)
    scripts: list[Script] = field(default_factory=list)
    name: str = ""


class Pipeline(NamedTuple):
    """Commands joined by ``|``. *joint* is the operator in front of the pipeline, and *with_errors* names ``|&``."""

    commands: tuple[Command, ...]
    joint: str
    background: bool
    with_errors: bool


Script = tuple[Pipeline, ...]


def values_in(node: object) -> frozenset[str]:
    """The keys of all values in the commands and words below *node*."""
    if isinstance(node, Part) and node.kind == VALUE:
        return frozenset({node.text})
    if isinstance(node, Command):
        node = (node.words, node.assignments, node.redirects, node.scripts)
    if isinstance(node, Redirect):
        node = node.word
    if not isinstance(node, (tuple, list)):
        return frozenset()
    return frozenset().union(*map(values_in, node))


def joined(parts: list[Part] | Word) -> Word:
    """The parts with neighbouring texts of the same kind as one."""
    found: list[Part] = []
    for part in parts:
        if found and part.kind == TEXT == found[-1].kind and part.quoted == found[-1].quoted:
            found[-1] = Part(TEXT, found[-1].text + part.text, part.quoted)
        elif part.kind != TEXT or part.text:
            found.append(part)
    return tuple(found)


def constant(word: Word) -> str | None:
    """The text of *word* when it holds nothing else."""
    return "".join(part.text for part in word) if all(part.kind == TEXT for part in word) else None
