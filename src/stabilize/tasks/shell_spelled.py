"""The texts that the words and variables of a shell command can be, as far as the command itself shows them.

They tell which program or builtin a word such as ``$tool`` starts.
"""

from __future__ import annotations

import re
from itertools import takewhile
from typing import TYPE_CHECKING

from stabilize.tasks.shell_held import EVERY, NOTHING, OPEN, Held, either
from stabilize.tasks.shell_names import ANY, LOADED, NUMBER, Argument
from stabilize.tasks.shell_outputs import prints_digits
from stabilize.tasks.shell_parts import (
    ARITHMETIC,
    COMMAND,
    TEXT,
    VALUE,
    VARIABLE,
    Command,
    EndlessError,
    Part,
    Script,
    Word,
    constant,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

INTEGERS = frozenset(
    ("BASHPID", "RANDOM", "SRANDOM", "SECONDS", "LINENO", "HISTCMD", "OPTIND", "COLUMNS", "LINES", "SHLVL", "HISTSIZE")
)
NUMBERS = INTEGERS | {
    *("PPID", "UID", "EUID", "EPOCHSECONDS", "EPOCHREALTIME", "BASH_SUBSHELL", "PIPESTATUS"),
    *("#", "?", "$", "!"),
}
SHOWS_ALL = frozenset(
    (
        "BASH_COMMAND",
        "BASH_EXECUTION_STRING",
        "BASH_ARGV",
        "BASH_ALIASES",
        "BASH_CMDS",
        "HISTFILE",
        "BASH_SOURCE",
        "BASH_ARGV0",
    )
)
POSITIONAL = re.compile(r"[0-9@*]+")
_SET_BY_SHELL = (
    (re.compile("BASH"), "/bin/bash"),
    (re.compile("(?:OLD)?PWD"), f"/{ANY}"),
    (re.compile("BASH_.*|FUNCNAME|DIRSTACK|MAPFILE|REPLY|OPTARG|HOST(?:NAME|TYPE)|MACHTYPE|OSTYPE|TERM|SHELL"), ANY),
    (re.compile("(?:BASH|SHELL)OPTS|PS[124]|COMP_.*|GROUPS"), ANY),
)
SET_BY_SHELL = re.compile(
    "-|BASH.*|(?:OLD)?PWD|FUNCNAME|DIRSTACK|HOST(?:NAME|TYPE)|MACHTYPE|OSTYPE|TERM|SHELL|PATH|PS[124]|COMP_.*|GROUPS|SHELLOPTS"
)
WILDCARD = re.compile(r"[*?\[]")
PATH = "/usr/bin:/bin"
_BUILTIN = ("echo", "printf", "command", "type")
BRACES = re.compile(r"\{.*(?:,|\.\.).*\}", re.DOTALL)
MOST_TEXTS, MOST_LISTS = 40, 100
EXACT_ROUNDS, PREFIX_ROUNDS = 5, 12
_MASKED = {code: 0xE100 + code for code in range(1, 128) if not chr(code).isalnum()}
SHOWN = {hidden: code for code, hidden in _MASKED.items()}
LONGEST_TEXT = 4000
LATEST = 1 << 60
MOST_STEPS, STEP = 40_000, 64


def makes_words(word: Word) -> bool:
    """Whether a shell can put several words, such as the names of files, in the place of *word*."""
    plain = "".join(part.text if part.kind == TEXT and not part.quoted else "x" for part in word)
    return (WILDCARD.search(plain) is not None and plain != "[") or BRACES.search(plain) is not None


class Spelled:
    """What is known about a command, and the texts that its words can be."""

    def __init__(self, values: Mapping[str, str], environment: Mapping[str, str], *, sh: bool, foreign: bool) -> None:
        self.values = dict(values)
        self.environment = environment
        self.sh = sh
        self.foreign = foreign
        self.variables: dict[str, Held] = {}
        self.spelled: dict[str, frozenset[str]] = {}
        self.lists: dict[str, dict[int, list[tuple[Argument, ...]]]] = {}
        self.calls: dict[str, list[tuple[Argument, ...]]] = {}
        self.references: dict[str, str] = {}
        self.stores: dict[tuple[str, int], Held] = {}
        self.pieces: dict[str, Held] = {}
        self.last: dict[Held, None] = {}
        self.recent: tuple[Held, ...] | None = None
        self.defined: set[str] = set()
        self.found: dict[str, bool] = {}
        self.past_functions = False
        self.said = NOTHING
        self.marks: set[str] = set()
        self.codes: list[Part] = []
        self.exposed: list[Held] = []
        self.scripts: dict[str, Script] = {}
        self.names: dict[str, int] = {}
        self.steps = 0
        self.round = 0
        self.seen: dict[str, None] = {}
        self.searched = 0
        self.looked = 0
        self.forms: list[str] = []
        self.name_shell: list[str] = []
        self.names_elsewhere: frozenset[str] = frozenset()
        self.running = False
        self.level = 0
        self.changed = False
        self.time = 0
        self.main: Script = ()
        self.settled = True
        self.certain: set[str] = set()
        self.fixed = False
        self.anytime = False
        self.captured = False
        self.function = ""
        self.input = OPEN

    def step(self, length: int = 0) -> None:
        """Count a command or a text of *length* characters. Texts of a command that hold each other can be endless."""
        self.steps += 1 + length // STEP
        if self.steps > MOST_STEPS:
            raise EndlessError("too many texts")

    def grow(self, where: dict[str, Held], name: str, held: Held) -> None:
        old = where.get(name, NOTHING)
        new = either(old, held)
        if new != old:
            where[name] = new
            self.changed = True

    def mark(self, *marks: str) -> None:
        """Remember a fact about the whole command."""
        if not self.marks.issuperset(marks):
            self.marks.update(marks)
            self.changed = True

    def with_texts(self, name: str, texts: frozenset[str]) -> frozenset[str]:
        """The texts that the variable *name* can be when it can also be one of *texts*.

        A text can be made of an earlier one, as in ``PATH="/bin:$PATH"``, and these have no end. After some rounds the
        beginning of such a text stands for all texts that begin with it.
        """
        old = self.spelled.get(name, frozenset())
        if f"many {name}" in self.marks:
            return old
        new = texts - old
        if old and self.round > EXACT_ROUNDS:
            new = frozenset(self.beginning(text, old) for text in new if not self.is_covered(text, old))
        if len(old | new) > MOST_TEXTS or any(len(text) > LONGEST_TEXT for text in new):
            self.mark(f"many {name}")
            return frozenset({ANY})
        return old | new

    @staticmethod
    def is_covered(text: str, known: frozenset[str]) -> bool:
        return any(one.endswith(ANY) and text.startswith(one.removesuffix(ANY)) for one in known)

    def beginning(self, text: str, known: frozenset[str]) -> str:
        """The longest beginning that *text* shares with one of *known*, followed by anything."""
        if self.round > PREFIX_ROUNDS:
            return ANY
        shared = (takewhile(lambda at: at[0] == at[1], zip(text, one, strict=False)) for one in known)
        return max(("".join(char for char, _ in one) for one in shared), key=len).rstrip(ANY) + ANY

    def shifts(self) -> bool:
        """Whether ``$1`` and so on can stand for later arguments of a call."""
        return not self.marks.isdisjoint((f"shifts {self.function}", "shifts all"))

    def spell_variable(self, name: str) -> frozenset[str]:
        """The texts that a variable can be at any time, with ``ANY`` for what the command does not show."""
        name = self.references.get(name, name)
        if POSITIONAL.fullmatch(name):
            calls = self.calls.get(self.function, [])
            if name == "0":
                return frozenset({ANY})
            if any(one.splits for call in calls for one in call):
                return frozenset({ANY})
            if name in "@*":
                return frozenset({ANY})
            if self.shifts():
                return frozenset({"", *(text for call in calls for one in call for text in one.texts)})
            at = int(name) - 1
            return frozenset(text for call in calls for text in (call[at].texts if at < len(call) else {""})) or (
                frozenset({""})
            )
        if name in NUMBERS:
            return frozenset({NUMBER})
        if name in SHOWS_ALL or name in ("_", "-") or name in self.lists:
            return frozenset({ANY})
        texts = set(self.spelled.get(name, ()))
        if self.anytime or name not in self.certain or not texts:
            texts.add(self.environment.get(name, PATH if name == "PATH" else ""))
        if "loaded" in self.marks and name not in self.environment:
            texts.add(LOADED)
        texts |= {text for known, text in _SET_BY_SHELL if known.fullmatch(name)}
        if "loaded own" in self.marks:
            texts.add(ANY)
        if f"unset {name}" in self.marks:
            texts.add("")
        if f"longer {name}" in self.marks:
            texts |= {text if text.endswith(ANY) else text + ANY for text in texts}
        if f"edited {name}" in self.marks:
            texts |= {form for text in texts for form in (text.lower(), text.upper(), text.capitalize())}
        if not self.marks.isdisjoint((f"counted {name}", f"counted {EVERY}", f"integer {name}")):
            texts.add(NUMBER)
        return frozenset(texts) if len(texts) <= MOST_TEXTS else frozenset({ANY})

    def spell(self, word: Word, *, masked: bool = False) -> frozenset[str]:
        """The texts that *word* can be. With *masked* the characters that a shell does not split are other ones."""
        if makes_words(word) or (word and word[0].text.startswith("~") and not word[0].quoted):
            return frozenset({ANY})
        found = {""}
        for part in word:
            options = self.spell_part(part)
            if masked and (part.quoted or part.kind == TEXT):
                options = frozenset(text.translate(_MASKED) for text in options)
            if len(found) * len(options) > MOST_TEXTS:
                options = frozenset({ANY})
            found = {one + other for one in found for other in options}
        return frozenset(found)

    def spell_part(self, part: Part) -> frozenset[str]:
        if part.kind == TEXT:
            return frozenset({part.text})
        if part.kind == VALUE:
            return frozenset({self.values[part.text]})
        if part.kind == COMMAND:
            return self.printed(part.script)
        if part.kind == ARITHMETIC or part.operator == "length":
            return frozenset({NUMBER})
        if part.kind == VARIABLE and part.key is None:
            if part.operator == "":
                return self.spell_variable(part.text)
            if part.operator in ("-", ":-", "=", ":="):
                texts = self.spell_variable(part.text)
                return (texts - {""} if part.operator[0] == ":" else texts) | self.spell(part.word)
            if part.operator in ("+", ":+"):
                return self.spell(part.word) | {""}
        return frozenset({ANY})

    def is_own(self, name: str) -> bool:
        raise NotImplementedError

    def counts(self, command: Command) -> bool:
        """Whether a command prints only digits."""
        words = [None if makes_words(word) else constant(word) for word in command.words]
        name = words[0] if words and command.kind == "simple" else None
        if name is None or f"function {name}" in self.marks or self.is_own(name):
            return False
        return prints_digits(name, words[1:])

    def printed(self, script: Script) -> frozenset[str]:
        """The texts that simple commands such as ``command -v name || echo name`` print."""
        found: set[str] = set()
        if len(script) == 1 and self.counts(script[0].commands[-1]):
            return frozenset({NUMBER})
        for pipeline in script:
            (command, *others) = pipeline.commands
            words = [constant(word) for word in command.words]
            name = words[0] if words else None
            if others or pipeline.joint not in ("", "||") or command.kind != "simple" or command.assignments:
                return frozenset({ANY})
            if any(redirect.descriptor != "2" for redirect in command.redirects) or None in words or name is None:
                return frozenset({ANY})
            rest = [word or "" for word in words[1:]]
            is_other = f"function {name}" in self.marks or (name not in _BUILTIN and self.is_own(name))
            if is_other or WILDCARD.search("".join(rest)):
                return frozenset({ANY})
            if BRACES.search("".join(rest)) or "~" in "".join(rest) or "\\" in "".join(rest):
                return frozenset({ANY})
            if name == "echo" and not any(word.startswith("-") and set(word) <= set("-neE") for word in rest):
                texts = {" ".join(rest)}
            elif name == "echo" and len(rest) == 1:
                texts = {""} if set(rest[0]) <= set("-neE") and len(rest[0]) > 1 else {rest[0]}
            elif name == "printf" and len(rest) == 1 and not re.search(r"[%\\]|\A-", rest[0]):
                texts = {rest[0]}
            elif rest and name in ("command", "type", "which") and (name == "which") == (len(rest) == 1):
                texts = {rest[-1], ""} if name == "which" or rest[:-1] in (["-v"], ["-p"], ["-P"]) else {ANY}
            elif name == "mktemp" and rest in ([], ["-d"]):
                texts = {f"./tmp.{ANY}"}
            elif name == "basename" and len(rest) == 1:
                texts = {rest[0].rstrip("/").rpartition("/")[2]}
            else:
                return frozenset({ANY})
            if pipeline.joint == "||":
                found.discard("")
            found |= texts
        return frozenset(found or {""})
