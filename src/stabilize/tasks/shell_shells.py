"""The shells that a command starts, and the code that they get from a word, a file or their input."""

from __future__ import annotations

import functools
import itertools
import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_escapes import decoded_once
from stabilize.tasks.shell_fields import Fields
from stabilize.tasks.shell_held import ALL_NAMES, NOTHING, OPEN, Held, edited, either, is_value, of_text
from stabilize.tasks.shell_names import ANY, MARK, Argument
from stabilize.tasks.shell_options import options
from stabilize.tasks.shell_parts import PROCESS, VALUE, EndlessError, UnreadableError
from stabilize.tasks.shell_spelled import INTEGERS
from stabilize.tasks.shell_texts import OWN_PROCESS

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

SHELL = re.compile(r"(?:r?ba|da|a|z|k|mk|pdk|ok|lk|ya|po|hu|fi|c|tc)?sh[-.\d]*")
_BASH = re.compile(r"(?:(?:r?ba|da|a)?sh)[-.\d]*")
_EVALUATES = re.compile(
    r"\(\(|\$\[|\$\{|\[|@P|(?<![\w-])(?:let|declare|typeset|local|export|readonly|read|mapfile|readarray|getopts|unset"
    rf"|printf|test|wait|PS\d|BASH_ENV|ENV)(?![\w-])|(?<!\w)(?:{'|'.join(sorted(INTEGERS))})\+?="
)
_QUOTED = re.compile(r"\\\n|['\"\\]")
_NAMES_SHELL = re.compile(r"(?<![\w.-])(?:r?ba|da|a|z|k|mk)?sh(?![\w.-])")
_LIST = re.compile(r"(?<!\$)\[(?=[\"']?[\w./\]-])")
_STARTS_SHELL = re.compile(r"system|popen|getline|\bshell|\bexec|\bqx|`")
_COUNTS = re.compile(r"\$\(\(|\$\[|\[\[|@P|(?<![\w-])(?:let|declare|typeset)(?![\w-])")
_ELEMENT = re.compile(r"\]\+?=")
_CAN_NAME_ANYTHING = re.compile(r"[$`{*?]")
_START_FILES = (".bashrc", ".bash_profile", ".bash_login", ".profile", ".bash_logout")
CODE_OPTION = frozenset(("su", "flock", "script", "runuser"))
CODE_WORDS = frozenset(("watch", "parallel"))
CODE_INPUT = frozenset(("at", "batch"))


def evaluates(text: str) -> bool:
    """Whether *text* has a word or a sign with which a shell evaluates a text, also one in parts such as ``l'e't``."""
    return _EVALUATES.search(text) is not None or _EVALUATES.search(_QUOTED.sub("", text)) is not None


def starts_evaluation(text: str) -> bool:
    """Whether *text*, which another program gets, can start a shell that evaluates a text."""
    if ANY in text:
        return _NAMES_SHELL.search(text) is not None or _STARTS_SHELL.search(text) is not None
    if _NAMES_SHELL.search(text):
        return evaluates(text if _ELEMENT.search(_QUOTED.sub("", text)) else _LIST.sub("", text))
    return _STARTS_SHELL.search(text) is not None and _COUNTS.search(text) is not None


class Shells(Fields):
    def call(self, arguments: tuple[Argument, ...], given: Held) -> tuple[Held, Held]:
        raise NotImplementedError

    def code(self, arguments: Sequence[Argument], *, apart: bool = False) -> Held:
        raise NotImplementedError

    def read(self, text: str, *, apart: bool = False) -> Held:
        raise NotImplementedError

    def pass_arguments(self, function: str, arguments: tuple[Argument, ...]) -> None:
        raise NotImplementedError

    def guess(self, arguments: tuple[Argument, ...], given: Held) -> Held:
        raise NotImplementedError

    def unknown(self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held) -> Held:
        raise NotImplementedError

    def run_words(self, name: str, arguments: Sequence[Argument], given: Held) -> None:
        """The programs that give some of their words, or their input, to a shell."""
        if name in CODE_INPUT:
            self.run_texts(given)
        words = [one.text for one in arguments]
        if name in ("su", "runuser", "script") and any(
            re.match(r"-\w*c.|--command=", word) for one in arguments for word in one.texts
        ):
            raise UnreadableError("code in one word with an option")
        if name in CODE_OPTION:
            for number, word in enumerate(words[:-1]):
                if word is not None and re.fullmatch(r"-\w*c|--command", word):
                    code = arguments[number + 1 : number + 2]
                    self.in_shell("", (), given, functools.partial(self.code, code, apart=True))
        elif name in CODE_WORDS:
            found = options(name, words)
            if not found.listed:
                raise UnreadableError("an option that is not known")
            code = arguments[found.others[0] :] if found.others else ()
            if name == "parallel":
                if any(one.text is None or evaluates(one.text) for one in code):
                    self.expose(given)
                self.mark("shifts all")
            self.in_shell("", (Argument(frozenset({ANY}), given, True),), given, lambda: self.code(code, apart=True))

    def shell(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        """A shell that a command starts, with code in a word, in a file or in its input."""
        if not _BASH.fullmatch(name):
            if len(arguments) > 1 and arguments[0].text == "-c" and [one.kind for one in arguments[1].word] == [VALUE]:
                return self.unknown(name, arguments, [one.text for one in arguments], given)
            raise UnreadableError("another shell")
        if not name.lstrip("r").startswith("bash"):
            self.mark("echo reads codes")
        at, letters = 0, ""
        while at < len(arguments):
            text = arguments[at].text
            if text is None:
                if any(re.match(rf"[-+]|{ANY}(?![^{ANY}]*/)", one) for one in arguments[at].texts):
                    raise UnreadableError("an option that is not known")
                break
            if text in ("-", "--") or not re.match("[-+].", text):
                at += text in ("-", "--")
                break
            at += 1
            if text.startswith("--"):
                at += text in ("--rcfile", "--init-file")
            else:
                letters += text[1:]
                at += len(re.findall("[oO]", text))
        rest = tuple(arguments[at:])
        long = [one.text or "" for one in arguments[:at] if (one.text or "").startswith("--")]
        if not {"i", "l", "--login"}.isdisjoint([*letters, *long]) and self.can_be_written(_START_FILES, runs=True):
            raise UnreadableError("a start file of a shell")
        if any(one.startswith(("--rcfile", "--init-file")) for one in long):
            raise UnreadableError("a start file of a shell")
        if not {"x", "v", "--verbose"}.isdisjoint([*letters, *long]):
            self.mark("traced")
        if "c" in letters:
            for one in rest[1:2]:
                self.grow(self.pieces, "own name", one.held)
            return (
                self.in_shell(str(sorted(rest[0].texts)), rest[2:], given, lambda: self.code(rest[:1], apart=True))
                if rest
                else NOTHING
            )
        if rest and "s" not in letters:
            return self.in_shell(str(sorted(rest[0].texts)), rest[1:], given, lambda: self.run_file(rest[:1]))
        return self.in_shell("input", rest, given, lambda: self.run_texts(given))

    def expose_elsewhere(self, arguments: Sequence[Argument], own: Held) -> None:
        """Code for a shell in a word, or in a text that the command writes, which an unknown program can start.

        *own* is what the program gets. It finds the exported variables that the code names.
        """
        for one in arguments:
            for text in one.texts if not one.held.keys else ():
                if starts_evaluation(text):
                    self.expose(either(own, of_text(text)))
                    if ANY in text:
                        self.names_elsewhere = ALL_NAMES
        for seen in itertools.islice(self.seen, self.searched, None):
            for form in (seen, *decoded_once(seen)):
                text = MARK.sub(self.shown_mark, form)
                if starts_evaluation(text):
                    self.names_elsewhere |= ALL_NAMES if ANY in text else of_text(text).names
        self.searched = len(self.seen)
        names = self.names_elsewhere
        if "all exported" not in self.marks:
            exported = frozenset(mark.removeprefix("exported ") for mark in self.marks if mark.startswith("exported "))
            names = exported if not names.isdisjoint(ALL_NAMES) else names & exported
        if names:
            self.expose(Held(names=names))

    def shown_mark(self, match: re.Match[str]) -> str:
        return ANY if f"open code {match[1]}" in self.marks else match[0]

    def in_shell(self, name: str, arguments: tuple[Argument, ...], given: Held, run: Callable[[], Held]) -> Held:
        """Run code with *arguments* as its ``$1`` and so on, and with *given* as its input."""
        outer, input_ = self.function, self.input
        self.function, self.input = f" {name}", given
        self.pass_arguments(self.function, arguments)
        output = run()
        self.function, self.input = outer, input_
        return output

    def run_file(self, arguments: Sequence[Argument]) -> Held:
        """The commands of a file. They are known only as far as the command itself writes them."""
        file, texts = arguments[0], arguments[0].texts
        if len(arguments) > 1:
            self.pass_arguments(self.function, tuple(arguments[1:]))
        self.grow(self.pieces, "own name", file.held)
        if any(OWN_PROCESS.search(text) for text in texts):
            return self.run_texts(either(file.held, self.input, self.descriptor()))
        if any(part.kind == PROCESS for part in file.word) or not texts.isdisjoint(("-", "/dev/stdin", "/dev/fd/0")):
            return self.run_texts(either(file.held, self.input))
        if not self.can_be_written(texts, runs=True):
            return self.unknown("", arguments, [], NOTHING)
        self.mark("loaded own")
        return either(self.run_texts(self.stored()), edited(self.stored()), OPEN)

    def run_texts(self, code: Held) -> Held:
        """Read each text of the command as code, because one of them is the code that a shell gets.

        *code* is what the shell gets. It can be made of several texts, and one of them can evaluate the next.
        """
        if self.running:
            return OPEN
        if code.made or any(evaluates(text) for text in self.seen):
            self.expose(code)
        if code.made:
            self.expose(Held(names=ALL_NAMES))
        if not is_value(code):
            self.grow(self.pieces, "loaded", code)
        state = self.anytime, self.function, self.fixed, self.input, self.level
        self.running = True
        found = [OPEN]
        try:
            for text in dict.fromkeys(form for seen in list(self.seen) for form in (seen, *decoded_once(seen))):
                try:
                    found.append(self.read(text))
                except EndlessError:
                    raise
                except UnreadableError:
                    self.anytime, self.function, self.fixed, self.input, self.level = state
                    if evaluates(text) or _CAN_NAME_ANYTHING.search(text):
                        raise
        finally:
            self.running = False
        return either(*found)
