"""The shells that a command starts, and the code that they get from a word, a file or their input."""

from __future__ import annotations

import functools
import itertools
import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_called import called, names_as_code
from stabilize.tasks.shell_escapes import decoded_once
from stabilize.tasks.shell_fields import Fields
from stabilize.tasks.shell_held import ALL_NAMES, NOTHING, OPEN, Held, edited, either, is_value, of_text
from stabilize.tasks.shell_names import ANY, MARK, Argument, can_be_file
from stabilize.tasks.shell_options import Options, options
from stabilize.tasks.shell_outputs import CODES
from stabilize.tasks.shell_parts import PROCESS, VALUE, EndlessError, UnreadableError
from stabilize.tasks.shell_spelled import INTEGERS
from stabilize.tasks.shell_texts import OWN_PROCESS

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Iterable, Sequence

SHELL = re.compile(r"(?:r?ba|da|a|z|k|mk|pdk|ok|lk|ya|po|hu|fi|c|tc)?sh[-.\d]*")
_BASH = re.compile(r"(?:(?:r?ba|da|a)?sh)[-.\d]*")
_EVALUATES = re.compile(
    r"\(\(|\$\[|\$\{|\[|@P|(?<![\w-])(?:let|declare|typeset|local|export|readonly|read|mapfile|readarray|getopts|unset"
    rf"|printf|test|wait|PS\d|BASH_ENV|ENV)(?![\w-])|(?<!\w)(?:{'|'.join(sorted(INTEGERS))})\+?="
)
OWN_PROGRAM = re.compile(r"/proc/.*/exe", re.DOTALL)
COPIES_SHELL = re.compile(r"[\"'=:]\S*/(?:(?:r?ba|da|a|z|k|mk)?sh(?![\w.-])|proc/\S*/exe)")
_RUNS_WORDS = re.compile(r"(?<![\w.-])(?:(?:[a-z]*sh|eval|source|trap|xargs|env)(?![\w.-])|\.\s)|\A\.\Z")
_QUOTED = re.compile(r"\\\n|['\"\\]")
_NAMES_SHELL = re.compile(r"(?<![\w.-])(?:r?ba|da|a|z|k|mk)?sh(?![\w.-])")
_LIST = re.compile(r"(?<!\$)\[(?=[\"']?[\w./\]-])")
_STARTS_SHELL = re.compile(r"(?i:Command[= ])|system|popen|getline|\bshell|\bexec|\bqx|`")
_FOREIGN = re.compile(r"\$?ENV\s*(?:\{\s*[\"']?\w+[\"']?\s*\}|\[[^\]\n]*\])|process\.env\.\w+|\blet\s+\w+\s*=\s")
_COMPARES = r"\s-(?:eq|ne|lt|le|gt|ge)\s"
_EVALUATES_MORE = re.compile(
    r"\(\((?:(?!\)\)).)*[$`]|\$\[[^\]]*[$`]|(?<![\w-])(?:let\s[^;\n]*[$`]|(?:read|mapfile|readarray)\s)"
    rf"|\[\[(?:(?!\]\]).)*(?:[$`](?:(?!\]\]).)*{_COMPARES}|{_COMPARES}(?:(?!\]\]).)*[$`])",
    re.DOTALL,
)
_COUNTS = re.compile(r"\$\(\(|\$\[|\[\[|@P|(?<![\w-])(?:let|declare|typeset)(?![\w-])")
_ELEMENT = re.compile(r"\]\+?=")
_CAN_NAME_ANYTHING = re.compile(r"[$`{*?]")
_START_FILES = (".bashrc", ".bash_profile", ".bash_login", ".profile", ".bash_logout")
_ONE_WORD, _GIVES_VARIABLE = re.compile(r"[\w.-]*"), re.compile(r"\w+=")
_SHORT = re.compile(r"-\w")
_SETS_SHELL = re.compile(r"SHELL=(?:.*/)?(?!sh\Z|dash\Z)[^/]+")
_RUNS_CODE = re.compile(rf"{CODES.pattern}|[gmn]?awk|sed|gsed|expect")
_CALLS = re.compile(r"[(`]|exec|system|spawn")
_USES_SHELL = frozenset((
    "split", "make", "gmake", "vi", "vim", "nvim", "vimdiff", "view", "ex", "ed", "emacs", "less", "more", "man",
    "tmux", "screen", "entr", "fzf", "mc", "socat", "xterm",
))  # fmt: skip
CODE_OPTION = frozenset(("su", "flock", "script", "runuser"))
CODE_WORDS = frozenset(("watch", "parallel"))
_MAKEFILES = ("Makefile", "makefile", "GNUmakefile")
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


def starts_in_shell(text: str) -> bool:
    """Whether *text* evaluates a text when a program gives it to the shell that ``SHELL`` names."""
    return _ONE_WORD.fullmatch(text) is None and evaluates(_LIST.sub("", text))


def names_evaluated(text: str) -> frozenset[str]:
    """The names in *text*, if it evaluates a text when some program gives it to a shell."""
    own = _FOREIGN.sub(" ", text)
    return of_text(own).names if starts_in_shell(own) else NOTHING.names


def code_places(name: str, words: Sequence[str | None], found: Options) -> list[int]:
    """The numbers of the words that ``su``, ``flock`` or ``script`` gives to a shell as code."""
    others = [at for at in found.others if words[at] != "-"]
    if name == "flock":
        behind = [words[at] for at in others[1:2]]
        if None in behind or (behind and re.fullmatch("--c.*", behind[0] or "") and behind != ["--command"]):
            raise UnreadableError("an option that is not known")
        return others[2:3] if behind in (["-c"], ["--command"]) else []
    if len(others) > 1 and not (name == "runuser" and "u" in found.letters):
        raise UnreadableError("words for a shell of another user")
    places = [(at, text) for letter, at, text in found.given if letter == "c"]
    if any(words[at] != text for at, text in places):
        raise UnreadableError("code in one word with an option")
    return [at for at, _ in places]


class Shells(Fields):
    def program(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        raise NotImplementedError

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

    def shown(self, arguments: Sequence[Argument]) -> list[str | None]:
        raise NotImplementedError

    def run_words(self, name: str, arguments: Sequence[Argument], given: Held) -> None:
        """The programs that give some of their words, or their input, to a shell."""
        if name in CODE_INPUT:
            self.run_texts(given)
        words = [one.text for one in arguments]
        if name not in CODE_OPTION | CODE_WORDS:
            return
        found = options(name, self.shown(arguments))
        if not found.known:
            raise UnreadableError("an option that is not known")
        if name in CODE_OPTION:
            places = code_places(name, words, found)
            for at in places:
                self.in_shell("", (), given, functools.partial(self.code, arguments[at : at + 1], apart=True))
            if name == "flock" and not places and len(found.others) > 1:
                at = found.others[1]
                for text in sorted(arguments[at].texts):
                    self.program(text, arguments[at + 1 :], given)
        else:
            code = arguments[found.others[0] :] if found.others else ()
            if name == "parallel":
                self.fill_words(code, given)
                self.mark("shifts all")
            self.in_shell("", (Argument(frozenset({ANY}), given, True),), given, lambda: self.code(code, apart=True))

    def run_behind(self, arguments: Sequence[Argument], given: Held) -> None:
        """A program that is not known can start the words behind its options: ``taskset -c 0 flock f -c code``.

        A word directly behind a short option can also be a file, as in ``gcc -o script main.c``.
        """
        was_option = True
        for at, one in enumerate(arguments):
            names = {text.rpartition("/")[2] for text in one.texts} & (CODE_OPTION | CODE_WORDS | _USES_SHELL)
            if names and arguments[at + 1 :]:
                state = self.anytime, self.function, self.fixed, self.input, self.level
                try:
                    for name in sorted(names):
                        self.program(name, arguments[at + 1 :], given)
                except UnreadableError as error:
                    if isinstance(error, EndlessError) or not at or not _SHORT.fullmatch(arguments[at - 1].text or ""):
                        raise
                    self.anytime, self.function, self.fixed, self.input, self.level = state
                return
            is_option = any(text.startswith(("-", ANY)) for text in one.texts)
            if not is_option and (not was_option or not at):
                return
            was_option = is_option

    def fill_words(self, words: Sequence[Argument], given: Held) -> None:
        """``parallel`` puts each word behind ``:::`` or ``--``, or a line of its input, into its command."""
        texts = [one.text for one in words]
        end = next(
            (at for at, text in enumerate(texts) if text is None or re.fullmatch(r":::+\+?|--", text)), len(texts)
        )
        if not end or re.match(r"\s*\{", texts[0] or ""):
            raise UnreadableError("commands in other words")
        if any(evaluates(text or "") or _RUNS_WORDS.search(text or "") for text in texts[:end]):
            filled = (either(one.held, *map(of_text, one.texts)) for one in words[end:])
            self.expose(either(given, *filled, self.stored()))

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

    def expose_elsewhere(self, name: str, arguments: Sequence[Argument], own: Held, given: Held) -> None:
        """Code for a shell in a word, or in a text that the command writes, which an unknown program can start.

        *own* is what the program gets, and *given* its input. It finds the exported variables that the code names.
        """
        shells = [f"SHELL={text}" for text in self.spelled.get("SHELL", ())]
        shells += (texts := [text for one in arguments for text in one.texts])
        starts, base = starts_evaluation, name.rpartition("/")[2]
        runs_code = _RUNS_CODE.fullmatch(base) or ("copies" in self.marks and self.is_own(name))
        codes = (*texts, *filter(_CALLS.search, self.seen)) if runs_code else ()
        uses = base in _USES_SHELL or any(map(_NAMES_SHELL.search, codes))
        uses = uses or self.can_be_shell(name)
        uses = uses or ("copies a shell" in self.marks and any("/" in text and self.is_own(text) for text in texts))
        uses = uses or (base == "git" and any("!" in text and _NAMES_SHELL.search(text) for text in texts))
        if uses or any(map(_SETS_SHELL.fullmatch, shells)):
            starts = starts_in_shell
            if "uses a shell" not in self.marks:
                self.mark("uses a shell")
                self.searched = 0
        for one in arguments:
            for text in one.texts:
                is_open = ANY in text and starts is starts_in_shell and not _GIVES_VARIABLE.match(text)
                if (ANY in text or not one.held.keys) and (starts_evaluation(text) or starts(text) or is_open):
                    self.expose(either(own, of_text(text)))
                    if ANY in text:
                        self.expose(either(own, self.kept(apart=True)))
                        self.names_elsewhere = ALL_NAMES
        for seen in itertools.islice(self.seen, self.searched, None):
            for form in (seen, *decoded_once(seen)):
                text = MARK.sub(self.shown_mark, form)
                if ANY not in text:
                    self.names_elsewhere |= names_evaluated(text)
                    if starts_in_shell(text) and _EVALUATES_MORE.search(text):
                        self.mark("evaluates more")
                if starts_evaluation(text) or ("uses a shell" in self.marks and starts_in_shell(text)):
                    self.names_elsewhere |= ALL_NAMES if ANY in text else of_text(text).names
        self.searched = len(self.seen)
        if "evaluates more" in self.marks:
            self.expose(own)
        self.names_elsewhere |= names_as_code(either(*self.code_elsewhere(base, texts, given, uses=uses)))
        names = self.names_elsewhere
        if "all exported" not in self.marks:
            exported = frozenset(mark.removeprefix("exported ") for mark in self.marks if mark.startswith("exported "))
            names = exported if not names.isdisjoint(ALL_NAMES) else names & exported
        if names:
            self.expose(Held(names=names))

    def code_elsewhere(self, base: str, texts: Sequence[str], given: Held, *, uses: bool) -> list[Held]:
        """What a shell of another program can read as code: files, variables, or the input *given* to the program."""
        found = [NOTHING]
        new = [form for seen in itertools.islice(self.seen, self.looked, None) for form in (seen, *decoded_once(seen))]
        self.looked = len(self.seen)
        self.forms += new
        self.name_shell += filter(_NAMES_SHELL.search, new)
        texts_seen = [MARK.sub(self.shown_mark, form) for form in (self.forms if uses else self.name_shell)]
        own = " ".join(texts)
        for text in (own, *texts_seen) if uses or _NAMES_SHELL.search(own) else texts_seen:
            files, names, reads = called(text)
            found += [self.variable(name) for name in names]
            found += self.code_in(files)
            found += [given] if reads and not (given.open and given.keys) else []
        if base in ("make", "gmake"):
            found += self.code_in((*_MAKEFILES, *texts))
        return [*found, given] if base == "script" else found

    def written(self, files: Iterable[str] = (ANY,)) -> list[Held]:
        """What the command itself has written into *files*, without what a program that is not known can keep."""
        named = [(one, held) for (one, _), held in self.stores.items() if one != ANY and one[:1] != "\0"]
        return [held for one, held in named if any(can_be_file(file, one) for file in files)]

    def code_in(self, files: Collection[str]) -> list[Held]:
        """What one of *files* holds. A program that got a text of the command can have made the file from it."""
        if not self.can_be_written(files, runs=True):
            return []
        found = self.written(files) or [Held(made=True)]
        return [one._replace(made=one.made or (one.open and not one.names.isdisjoint(ALL_NAMES))) for one in found]

    def can_be_shell(self, name: str) -> bool:
        """Whether *name* can be a file that the command has copied from a shell."""
        copies = [mark.removeprefix("can be a shell ") for mark in self.marks if mark.startswith("can be a shell ")]
        return ("copies a shell" in self.marks and self.is_own(name)) or any(can_be_file(name, one) for one in copies)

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
        if names := names_as_code(code):
            self.expose(either(code, Held(names=names)))
        if not is_value(code):
            self.grow(self.pieces, "loaded", code)
        if code.open and not code.keys and code != OPEN:
            self.run_unknown(code, apart=False)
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
