"""Tells which variables a shell command has surely set before it comes to a place.

Bash drops the rest of a line when an expansion fails there, and goes on with the next line. A trap, a function or
code from elsewhere can change a variable too. ``sets`` and ``is_harmless`` are for a command in which nothing of
this kind has come so far.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_parts import ARITHMETIC, CODE, LIST, TEXT, VARIABLE, Command, Pipeline, Word, constant

if TYPE_CHECKING:
    from collections.abc import Container

UNSETTLING = ("PS4", "BASH_ENV", "ENV", "BASHOPTS", "SHELLOPTS")
_FIXED = frozenset(("PS4", "UID", "EUID", "PPID", "SHELLOPTS", "BASHOPTS", "BASHPID", "BASH_VERSINFO"))
_CANNOT_FAIL = frozenset(
    ("", "-", ":-", "+", ":+", "?", ":?", "length", "#", "##", "%", "%%", "/", "//", "/#", "/%", "^", "^^", ",", ",,")
)
_KINDS = frozenset(("simple", "{", "(", "if", "while", "until", "for", "for ((", "case", "((", "[["))
_HARMLESS = frozenset((":", "[", "test", "cd", "echo", "exit", "export", "false", "printf", "pwd", "true", "type"))
_OTHER_BUILTINS = frozenset((
    ".", "alias", "autoload", "bg", "bind", "break", "builtin", "caller", "chdir", "command", "compgen", "complete",
    "compopt", "continue", "coproc", "declare", "dirs", "disown", "enable", "eval", "exec", "fc", "fg", "getopts",
    "hash", "help", "history", "jobs", "kill", "let", "local", "logout", "mapfile", "popd", "pushd", "read",
    "readarray", "readonly", "return", "select", "set", "shift", "shopt", "source", "suspend", "times", "trap",
    "typeset", "ulimit", "umask", "unalias", "unset", "wait",
))  # fmt: skip
_NAMED = re.compile(r"([A-Za-z_]\w*)=")


def sets(pipeline: Pipeline) -> list[str]:
    """The variables that a harmless pipeline surely sets."""
    command = pipeline.commands[0]
    if len(pipeline.commands) > 1 or pipeline.joint in ("&&", "||") or pipeline.background or command.redirects:
        return []
    if command.kind != "simple" or any(part.kind == LIST for one in command.assignments for part in one.word):
        return []
    if not command.words:
        return [one.name for one in command.assignments]
    if constant(command.words[0]) != "export":
        return []
    return [match[1] for word in command.words[1:] if (match := _exported(word))]


def is_harmless(command: Command, functions: Container[str]) -> bool:
    """Whether the shell surely goes on behind *command*, with its other variables as they are."""
    if command.kind == "function":
        return True
    names = [command.name, *(one.name for one in command.assignments)]
    if command.kind not in _KINDS or not _FIXED.isdisjoint(names) or any(one.key for one in command.assignments):
        return False
    texts = [one.word for one in command.assignments]
    words = [*command.words, *texts, *(one.word for one in command.redirects)]
    if not all(_expands(word) for word in words):
        return False
    if command.kind in ("((", "[[", "for (("):
        shown = "".join(part.text for word in command.words for part in word if part.kind == TEXT)
        if "[" in shown:
            return False
    if command.kind == "simple" and command.words:
        return _is_harmless_call(command.words, functions)
    return all(
        is_harmless(one, functions) for script in command.scripts for pipeline in script for one in pipeline.commands
    )


def _is_harmless_call(words: list[Word], functions: Container[str]) -> bool:
    name, rest = constant(words[0]), [constant(word) for word in words[1:]]
    if name is None or name in functions or name in _OTHER_BUILTINS or name.startswith("\\"):
        return False
    if name in ("[", "test"):
        return "-v" not in rest and "-R" not in rest and (None not in rest[:1] or len(rest) - (name == "[") > 2)
    if name == "printf":
        return bool(rest) and rest[0] is not None and not rest[0].startswith("-")
    if name == "export":
        return all(match is not None and match[1] not in _FIXED for match in map(_exported, words[1:]))
    return name in _HARMLESS or bool(re.fullmatch(r"[\w./-]+", name))


def _exported(word: Word) -> re.Match[str] | None:
    return _NAMED.match(word[0].text) if word[0].kind == TEXT else None


def _expands(word: Word) -> bool:
    """Whether no expansion in *word* can fail. A command in it fails on its own."""
    for part in word:
        if part.kind in (ARITHMETIC, CODE) or part.key is not None:
            return False
        if part.kind == VARIABLE and not (
            part.operator in _CANNOT_FAIL and _expands(part.word) and _expands(part.other)
        ):
            return False
        if part.kind == LIST and not all(item[0].kind != LIST and _expands(item) for item in part.items):
            return False
    return True
