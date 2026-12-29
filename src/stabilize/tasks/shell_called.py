"""The files and variables that a visible text gives to a shell as code, as in ``system("bash build.sh")``."""

from __future__ import annotations

import functools
import re
from typing import NamedTuple

from stabilize.tasks.shell_held import ALL_NAMES, NOTHING, Held
from stabilize.tasks.shell_names import ANY

_SHELL = r"(?:[\w./-]*/)?(?:r?ba|da|a|z|k|mk)?sh(?![\w.-])"
_CALL = re.compile(rf"(?<![\w.-])(?:(?P<shell>{_SHELL})|(?:source|\.)(?=\s))")
_OPTIONS = re.compile(r"(?:\s+(?:[-+]\w*[oO]\s+\w+|[-+][\w-]*))*")
_TARGET = re.compile(r"\s+[\"'\\]*([^\s;|&()<>\"'\\]+)")
_COMMAND = re.compile(r"(?:\A|[\s;|&(!=\"'`@])(\.{0,2}/[\w./-]+)")
_FILE, _VARIABLE = re.compile(rf"[\w./{ANY}-]+"), re.compile(r"\$\{?(\w+)")
_NOT_KNOWN = re.compile(rf"[$`*?\[{{{ANY}]")
_READS_CODE = re.compile(r"(?<![\w-])(?:eval|xargs|parallel)(?![\w-])")
_CODE_NAMES = frozenset(("let", "declare", "typeset", "local"))


class Called(NamedTuple):
    """The *files* that a shell runs, the *names* of variables that it can read as code, and if it *reads* input."""

    files: frozenset[str]
    names: frozenset[str]
    reads: bool


@functools.lru_cache(maxsize=512)
def called(text: str) -> Called:
    """What the shells run that *text* starts."""
    files = {match[1] for match in _COMMAND.finditer(text)}
    takes_all, reads = _READS_CODE.search(text) is not None, "xargs" in text
    for match in _CALL.finditer(text):
        given = _OPTIONS.match(text, match.end())
        words, end = (given[0], given.end()) if given else ("", match.end())
        target = _TARGET.match(text, end)
        if match["shell"] and re.search(r"\s-[a-z]*c", words):
            takes_all = takes_all or target is None or _NOT_KNOWN.match(target[1]) is not None
        elif target is None or re.search(r"\s-\w*s", words):
            takes_all = reads = True
        else:
            last = target[1].rpartition("/")[2]
            files.add(ANY if not last or _NOT_KNOWN.search(last) else last)
    if not takes_all:
        return Called(frozenset(files), NOTHING.names, reads)
    return Called(frozenset({*files, *_FILE.findall(text)}), frozenset(_VARIABLE.findall(text)), reads)


def names_as_code(held: Held) -> frozenset[str]:
    """The names that a shell evaluates when it reads a text that holds *held*, as far as the task can tell."""
    if held.made or held.joined or held.hidden:
        return ALL_NAMES
    evaluates = not held.names.isdisjoint(_CODE_NAMES) or not held.signs.isdisjoint("([")
    return held.names if evaluates and not (held.open and held.keys) else NOTHING.names
