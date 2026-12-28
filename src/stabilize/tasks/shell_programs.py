"""What the programs in a shell command do with the texts that they get.

A program can start a shell, write a text into a file, print it, or print a part of it. A program that is not listed
here can do all of that.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_held import (
    ALL_NAMES,
    ANY_SIGN,
    HIDES,
    NOTHING,
    OPEN,
    Held,
    decoded,
    edited,
    either,
    is_value,
    together,
)
from stabilize.tasks.shell_names import ANY, LOADED, Argument, can_be, can_be_file, is_known, reaches
from stabilize.tasks.shell_options import MANY, SYNTAX, Options, options
from stabilize.tasks.shell_outputs import (
    CODES,
    inserted,
    is_simple_sed,
    keeps_names,
    prints_digits,
    prints_field,
    reads_codes,
)
from stabilize.tasks.shell_parts import PROCESS, UnreadableError
from stabilize.tasks.shell_shells import CODE_INPUT, CODE_OPTION, CODE_WORDS, SHELL, Shells, evaluates
from stabilize.tasks.shell_spelled import PATH
from stabilize.tasks.shell_texts import NAMES, OPENED, OWN_FILES, OWN_PROCESS, PROMPTS, side_by_side

if TYPE_CHECKING:
    from collections.abc import Sequence

_SHELLS = ("sh", "bash", "dash", "ash", "rbash", "zsh", "ksh", "mksh", "busybox")
_REACHES_MORE = re.compile(
    r"ENVIRON|PROCINFO|SYMTAB|FUNCTAB|\bARG[VC]|getline|system|FILENAME|\benv\b|\$ENV|\$__|input|print[\s\S]*[|>]"
)
_PLACES = ("/bin/", "/usr/bin/", "/usr/local/bin/", "/sbin/", "/usr/sbin/", "/opt/homebrew/bin/")
_CAN_BE_WRITTEN = re.compile(r"\A(?![/" + LOADED + r"])|\A[/.]*(?:tmp|var/tmp|dev|proc)\b|\.\.")
_LOADED = {
    re.compile(program): (re.compile(names), re.compile(files))
    for program, names, files in (
        (
            r".*",
            r"(?:LD_|DYLD_)(?!LIBRARY_PATH).*|GCONV_PATH|LOCPATH|POSIXLY_CORRECT|_POSIX2_VERSION",
            r".*\.so",
        ),
        (r"python[\d.]*", r"PYTHON.*|HOME", r".*\.(?:py|pth)"),
        (r"jq", r"HOME", r".*\.jq"),
        (r"curl", r"CURL_.*|HOME|XDG_.*", r".*curlrc"),
        (r"git", r"GIT_.*|HOME|XDG_.*", r"\.?git.*|config"),
        (r"[gmn]?awk", r"G?AWK.*", r".*\.awk"),
        (r"[ef]?grep|zgrep", r"GREP_.*", r"grep"),
    )
}
_ASSIGNS = re.compile(r"(\w+)=")
_ONE_WORD = re.compile(r"[\w./:@,+%=-]+")
_IN_OPTION = re.compile(r"\A(?:--[\w-]+=|-\w*?[oO](?=.))")
_WRAPPERS = ("env", "timeout", "nice", "nohup", "stdbuf", "setsid", "busybox", "toybox", "sudo", "doas", "time",
             "ionice", "chronic")  # fmt: skip
_WHOLE = ("cat", "tee", "tac", "head", "tail", "sort", "uniq", "nl", "less", "more", "sponge", "grep", "egrep",
          "fgrep", "zcat", "column", "cut")  # fmt: skip
_EDITORS = ("sed", "gsed", "tr", "awk", "gawk", "mawk", "nawk", "rev", "fold", "fmt", "paste", "expand", "unexpand",
            "join", "comm", "strings", "jq", "wc")  # fmt: skip
_INSERTS = {"nl": "sd", "column": "o", "cut": "O"}
_OF_WORDS = frozenset((
    "basename", "dirname", "realpath", "expr", "seq", "date", "hostname", "whoami", "uname", "mktemp", "nproc", "id",
    "tty", "arch", "uuidgen", "sleep", "kill", "getconf", "groups", "logname", "uptime", "which", "true", "false",
    "pidof", "pgrep", "stat", "printf", "echo", "test", "[", "mkdir", "rmdir", "rm", "chmod", "chown", "sync",
))  # fmt: skip
_TELLS_NAMES = ("grep", "egrep", "fgrep", "head", "tail", "more", "less", "strings", "zcat")
_NO_OUTPUT = frozenset(
    ("mkdir", "rmdir", "rm", "chmod", "chown", "sleep", "kill", "sync", "true", "false", "test", "[")
)
_COPIES = frozenset(("cp", "mv", "ln", "install", "dd", "rsync", "split", "patch"))
_SHOWS_PROCESSES = frozenset((
    "ps", "pstree", "top", "htop", "btop", "atop", "glances", "procs", "lsof", "lsns", "fuser", "w", "systemctl",
    "pmap", "pidstat", "systemd-cgls", "strace", "ltrace", "gdb", "smem", "iotop", "ss", "netstat", "journalctl",
    "loginctl", "ausearch", "lastcomm", "jps", "jcmd",
))  # fmt: skip
_ONE_LINE = ("cat", "tee", "tac", "sort", "uniq", "less", "more", "sponge", "zcat")
_LISTED = sorted({*_WRAPPERS, *_WHOLE, *_EDITORS, *_OF_WORDS, *_COPIES, "git", "curl", "xargs", "find"} - {"["})
_NAMES_LISTED = re.compile(rf"(?:(?<![\w./-])|(?<=-\w))(?:[\w.-]*/)*(?:{'|'.join(_LISTED)})(?![\w.-])")


class Programs(Shells):
    def program(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        """What the program *name* prints. Another program can stand in its place."""
        output = self.listed_program(name, arguments, given)
        if not self.is_own(name):
            return output
        return either(output, self.unknown(name, arguments, [one.text for one in arguments], given))

    def listed_program(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        base = name.rpartition("/")[2]
        words = [one.text for one in arguments]
        if any(part.kind == PROCESS and part.operator == ">" for one in arguments for part in one.word):
            exported = self.pieces.get("exported", NOTHING)
            self.grow(self.pieces, "fed", either(given, exported, *(one.held for one in arguments)))
        if ANY in base and any(can_be(base, shell) for shell in (*_SHELLS, "env", "xargs")):
            return self.guess(tuple(arguments), given)
        if SHELL.fullmatch(base):
            return self.shell(base, arguments, given)
        if self.can_be_written([name], runs=True) and ("/" in name or self.is_own(name)):
            return either(self.run_file([Argument(frozenset({name})), *arguments]), self.anything())
        if base in _WRAPPERS:
            return self.wrapped(base, arguments, given)
        if base in ("xargs", "find", "fd"):
            return self.for_each(base, arguments, given)
        if any(OWN_PROCESS.search(text) for one in arguments for text in one.texts):
            self.mark("descriptors")
            self.store(self.anything(), (OPENED,))
            return self.anything()
        if base in _SHOWS_PROCESSES:
            self.started(arguments, given)
            self.unknown(name, arguments, words, given)
            return self.anything()
        if base in CODE_OPTION | CODE_WORDS | CODE_INPUT:
            self.run_words(base, arguments, given)
        started = self.started(arguments, given)
        if prints_digits(base, self.shown(arguments)):
            if base == "curl" and "/dev/null" not in words:
                self.unknown(name, arguments, words, given)
            if base == "jq" or base.startswith("python"):
                self.grow(self.pieces, "message", edited(either(self.stored(), given)))
            return started
        output = self.printed_by(base, arguments, words, given)
        if output.keys and reads_codes(base, words):
            output = output._replace(hidden=True)
        return either(output, started) if started != NOTHING else output

    def is_own(self, name: str) -> bool:
        """Whether a program can do something else than its name says.

        The command can make a file with that name, look for programs in a directory that it can write into, or give the
        program code or settings to load.
        """
        if "/" in name and (not name.startswith(_PLACES) or can_be(name, "..")):
            return True
        used = [mark.partition(" ")[2] for mark in self.marks if mark.startswith(("made ", "file "))]
        if self.loads_own(name.rpartition("/")[2], used):
            return True
        if "/" in name:
            return any(can_be_file(name, one) for one in used if is_known(one.rpartition("/")[2]))
        given = set(self.environment.get("PATH", PATH).split(":"))
        if "named any" in self.marks or any(place[:1] != "/" for place in given):
            return True
        places = {place for text in self.spelled.get("PATH", ()) for place in text.split(":")}
        if any(_CAN_BE_WRITTEN.search(place) or not is_known(place) for place in places - given):
            return True
        begins = tuple(f"{place}/" for place in given)
        made = [one for one in used if can_be_file(name, one)]
        if not places:
            made = [one for one in made if is_known(one.rpartition("/")[2]) or one.startswith(begins)]
        used += [mark.removeprefix("enters ") for mark in self.marks if mark.startswith("enters ")]
        return bool(made) and (bool(places) or any(reaches(one, place) for one in used for place in given))

    def shown(self, arguments: Sequence[Argument]) -> list[str | None]:
        """The words as far as the command shows them: None can be an option, and ``MANY`` any number of words."""
        return [self.shown_word(one) for one in arguments]

    def shown_word(self, one: Argument) -> str | None:
        if one.text is not None:
            return one.text
        texts = [self.values[key] for key in one.held.keys] if is_value(one.held) else []
        is_one = bool(texts) and not any(mark.startswith("separator ") for mark in self.marks)
        if one.splits and not (is_one and all(map(_ONE_WORD.fullmatch, texts))):
            return MANY if any(ANY in text for text in one.texts) else None
        if len(one.texts) == 1 and not next(iter(one.texts)).startswith(ANY):
            return next(iter(one.texts))
        own = [text for text in one.texts if not text.startswith(ANY)]
        from_elsewhere = not one.held.keys and not one.held.names
        can_be_option = any(text.startswith("-") for text in (*own, *texts))
        return None if can_be_option or not (texts or from_elsewhere or len(own) == len(one.texts)) else ANY

    def loads_own(self, name: str, files: Sequence[str]) -> bool:
        """Whether the program *name* can load code or settings that the command gives it."""
        lasts = [file.rpartition("/")[2] for file in files]
        return any(
            any(map(names.fullmatch, self.spelled)) or any(map(own.fullmatch, lasts))
            for program, (names, own) in _LOADED.items()
            if program.fullmatch(name)
        )

    def started(self, arguments: Sequence[Argument], given: Held) -> Held:
        """What a shell prints that one of *arguments* starts, as in ``docker exec app sh -c code``."""
        found = [NOTHING]
        for number, one in enumerate(arguments):
            names = [text.rpartition("/")[2] for text in one.texts]
            behind = arguments[number + 1 :]
            if any(ANY in name and any(can_be(name, shell) for shell in _SHELLS) for name in names):
                if any(re.fullmatch(r"-\w*c", word.text or "") for word in behind):
                    return self.guess(tuple(behind), given)
            elif any(SHELL.fullmatch(name) for name in names):
                for before in arguments[:number]:
                    self.set_for_program(before, always=False)
                found += [self.shell(name, behind, given) for name in names if SHELL.fullmatch(name)]
                break
        return either(*found)

    def printed_by(self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held) -> Held:
        held = together(*(one.held for one in arguments))
        if name in ("mkdir", "mktemp") and held.keys:
            self.store(edited(held), (NAMES,))
        if name in _NO_OUTPUT:
            tells = any(re.match(r"-[a-zA-Z]*[vc]|--|" + ANY, text) for one in arguments for text in one.texts)
            return edited(held) if tells else NOTHING
        if name in _OF_WORDS:
            if name == "pgrep" and not prints_digits(name, self.shown(arguments)):
                return self.anything()
            if name in SYNTAX and not options(name, self.shown(arguments)).listed:
                return self.unknown(name, arguments, words, given)
            held = either(held, self.pieces.get("exported", NOTHING))
            if name in ("basename", "dirname", "realpath", "which", "stat", "uname", "hostname", "mktemp"):
                return either(edited(held), NOTHING if held.keys else OPEN)
            return either(decoded(edited(held)), OPEN)
        if name in _WHOLE:
            found = options(name, self.shown(arguments))
            return self.whole(name, arguments, words, given, found)
        if name in _EDITORS:
            found = options(name, self.shown(arguments))
            return self.edit(name, arguments, words, given, found)
        if name in _COPIES:
            self.copy(arguments)
        return self.unknown(name, arguments, words, given)

    def sources(
        self, name: str, arguments: Sequence[Argument], given: Held, skipped: int, found: Options
    ) -> list[Held]:
        """What a program reads: its input, or the files in its words behind the first *skipped* ones."""
        while skipped and any(self.shown_word(arguments[at]) == MANY for at in found.others[:skipped]):
            skipped -= 1
        files = [arguments[at] for at in found.others[skipped:]] if name != "tr" else []
        held = [given] if files and given != OPEN else []
        for one in files:
            if any(part.kind == PROCESS for part in one.word):
                held.append(one.held)
            elif one.text not in ("-", "/dev/stdin"):
                held.append(self.file(one.texts))
                shown = len(files) > 1 or not found.certain or not set("HrRvlLf").isdisjoint(found.letters)
                if name in ("wc", "awk") or (name in _TELLS_NAMES and shown):
                    held.append(edited(one.held))
        if name.endswith("grep") and not {"r", "R", "d"}.isdisjoint(found.letters):
            held += [edited(self.file_names()), self.stored(), given]
        return held or [given]

    def whole(
        self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held, found: Options
    ) -> Held:
        """The programs that print the lines of their input, or a part of each line."""
        if not found.listed:
            return self.unknown(name, arguments, words, given)
        if name == "tee":
            files = {text for at in found.others for text in arguments[at].texts}
            self.mark(*(f"file {text}" for text in files))
            self.store(given, files)
            return edited(given) if any(OWN_FILES.search(text) for text in files) else given
        is_grep = name.endswith("grep")
        with_file = {"e", "f"} & set(found.letters)
        held = side_by_side(self.sources(name, arguments, given, 1 if is_grep and not with_file else 0, found))
        letters = set(found.letters)
        if (
            name == "sponge"
            or (name == "sort" and ("o" in letters or not found.certain))
            or (name == "uniq" and (found.others[1:] or not found.certain))
        ):
            self.write(edited(held), arguments)
        own = [arguments[at].held for letter, at, _ in found.given if letter in _INSERTS.get(name, "")]
        if own:
            held = side_by_side([edited(held), *map(edited, own)])
        if name == "cat" and letters - set("nbsu"):
            return edited(held)._replace(signs=ANY_SIGN)
        if name == "cut" and not prints_field(name, self.shown(arguments)):
            return edited(held)
        cuts = (
            (name == "cut" and not keeps_names(self.shown(arguments)))
            or (is_grep and "o" in letters)
            or (name in ("head", "tail") and "c" in letters)
        )
        if cuts or name in ("nl", "column"):
            held = held._replace(names=ALL_NAMES if held.names else held.names)
        if name in ("nl", "column") or (not found.certain and name not in _ONE_LINE and not is_grep):
            held = either(edited(held), inserted(name, words))
        return held

    def edit(
        self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held, found: Options
    ) -> Held:
        """The programs that change the text of their input."""
        has_code = name in ("sed", "gsed", "awk", "gawk", "mawk", "nawk", "jq")
        keeps_old = any(letter == "i" and text for letter, _, text in found.given) and name in ("sed", "gsed")
        if not found.listed or keeps_old or (has_code and "f" in found.letters):
            return self.unknown(name, arguments, words, given)
        elsewhere = has_code and "e" in found.letters and name != "jq"
        held = side_by_side(self.sources(name, arguments, given, 1 if has_code and not elsewhere else 0, found))
        program = [arguments[at] for at in found.others[:1]] if has_code else list(arguments)
        codes = [one.text for one in program]
        if elsewhere:
            program = [arguments[at] for letter, at, _ in found.given if letter == "e"]
            codes = [text if arguments[at].text else None for letter, at, text in found.given if letter == "e"]
        extra = [arguments[at].held for _, at, _ in found.given] if has_code else []
        if has_code:
            extra += [one.held for one in arguments if any(text.startswith(("-", ANY)) for text in one.texts)]
        if "awk" in name:
            extra += [
                one.held for one in arguments if any(re.match(rf"[A-Za-z_]\w*=|{ANY}", text) for text in one.texts)
            ]
        if name == "jq":
            program = list(arguments)
        by_words = together(*(one.held for one in program), *extra)
        own = self.inserted(name, arguments)
        if name == "tr":
            by_words = NOTHING if len(found.others) < 2 else by_words
            own = own._replace(names=ALL_NAMES if own.names else own.names)
        if name in ("rev", "wc", "comm"):
            own = NOTHING
        if prints_field(name, self.shown(arguments)):
            return held
        code = "\n".join(text or "$ENV" for text in codes)
        if (name in ("sed", "gsed") and not is_simple_sed(code)) or (
            _REACHES_MORE.search(code) or ("awk" in name and "@" in code)
        ):
            held = either(held, self.unknown(name, arguments, words, given))
        simple = name == "jq" and re.fullmatch(r"[\w.\[\]\s|\"?-]*", code)
        text = decoded(held) if name == "jq" else held
        text = text if simple else edited(text)
        if by_words.keys:
            text = together(text, decoded(edited(by_words._replace(signs=NOTHING.signs, names=NOTHING.names))))
        signs = own.signs if name != "jq" or not simple else NOTHING.signs
        result = text._replace(
            signs=text.signs | signs,
            names=text.names | own.names,
            open=text.open or own.open,
            hidden=text.hidden or own.hidden,
            made=text.made or bool(own.names),
        )
        if name in ("sed", "gsed") and "i" in found.letters:
            self.write(result, arguments)
        return result

    def unknown(self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held) -> Held:
        """A program that can read every file, keep what it gets, and print any part of it."""
        own = together(*(one.held for one in arguments), given if given != OPEN else NOTHING)
        exported = self.pieces.get("exported", NOTHING)
        held = together(own, self.stored(), exported)
        self.expose_elsewhere(arguments, either(own, self.stored()))
        if own.keys or exported.keys:
            self.store(edited(together(own, exported)))
        self.mark("moves")
        extra = self.inserted(name, arguments)
        if CODES.fullmatch(name) and self.stores:
            texts = [one for word in words for one in re.findall(r"[\w./-]+", word or "")]
            self.mark(*(f"file {text}" for text in texts))
        texts = [text for one in arguments for text in one.texts]
        self.mark(*(f"made {listed}" for text in texts for listed in _NAMES_LISTED.findall(text)))
        self.mark(*(f"enters {text}" for text in texts if text[:1] == "/" and is_known(text)))
        names = held.names | extra.names if given == OPEN or not given.names else ALL_NAMES
        made = bool(given.names) or CODES.fullmatch(name) is not None
        made = made or any(word and " " in word and evaluates(word) for word in words)
        if not held.keys:
            return Held(signs=extra.signs, open=True, names=names, made=made)
        hidden = held.hidden or extra.hidden
        if CODES.fullmatch(name) and not hidden:
            hidden = HIDES.search("\n".join([*self.seen, *given.names])) is not None
        return decoded(edited(held), web=True)._replace(
            signs=extra.signs, open=True, names=names, hidden=hidden, made=made or held.made
        )

    @staticmethod
    def inserted(name: str, arguments: Sequence[Argument]) -> Held:
        """The texts of the command that a program can put into its output."""
        unknown = either(*(one.held for one in arguments if one.text is None))
        own = either(inserted(name, [one.text for one in arguments]), Held(signs=unknown.signs, names=unknown.names))
        return own._replace(signs=ANY_SIGN, open=True, names=ALL_NAMES) if "\\" in unknown.signs else own

    def copy(self, arguments: Sequence[Argument]) -> None:
        """A program that writes a file from another. Each name can be that of a file with a text of the command."""
        texts = [text.rpartition("=")[2] for one in arguments for text in one.texts if not text.startswith("-")]
        self.mark("copies", *(f"made {text}" for text in texts))
        if self.stores and any(self.can_be_written(one.texts, runs=True) for one in arguments):
            self.mark(*(f"file {text}" for text in texts))

    def write(self, held: Held, arguments: Sequence[Argument]) -> None:
        """A program that writes *held* into a file that one of its words names."""
        self.copy(arguments)
        files = {_IN_OPTION.sub("", text) for one in arguments for text in one.texts}
        self.mark(*(f"file {file}" for file in files if file[:1] != "-"))
        self.store(held, files)

    def set_for_program(self, one: Argument, *, always: bool) -> None:
        """A word such as ``NAME=text`` that gives a variable to a program."""
        for text in one.texts:
            name = _ASSIGNS.match(text)
            if name is not None:
                held = one.held._replace(names=one.held.names - {name[1]})
                self.mark(f"exported {name[1]}")
                self.assign(name[1], held, frozenset({text[name.end() :]}))
            elif always and ANY in text.partition("=")[0]:
                self.expose(one.held)
                if any(can_be(text.partition("=")[0].partition(ANY)[0] + ANY, prompt) for prompt in PROMPTS):
                    self.prompt(one.held, frozenset({ANY}))

    def wrapped(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        """A program such as ``env`` or ``timeout`` that starts the program in its other words."""
        found = options(name, self.shown(arguments))
        if not found.listed:
            raise UnreadableError("an option that is not known")
        if name in ("sudo", "doas") and not {"s", "i"}.isdisjoint(found.letters):
            raise UnreadableError("a shell of another user")
        if name == "env" and not {"S", "a"}.isdisjoint(found.letters):
            raise UnreadableError("words in one text, or another name for a program")
        others = [arguments[at] for at in found.others]
        if name == "timeout":
            others = others[1:]
        while others and any(_ASSIGNS.match(text) or (ANY in text and name == "env") for text in others[0].texts):
            if others[0].text is None and not any("=" in text or text == ANY for text in others[0].texts):
                break
            self.set_for_program(others[0], always=True)
            others = others[1:]
        if others and any(text.startswith("-") for text in others[0].texts):
            raise UnreadableError("an option behind another word")
        if not others:
            return self.unknown(name, arguments, [one.text for one in arguments], given)
        if name == "time" and found.letters:
            self.mark("descriptors")
            self.store(edited(together(*(arguments[at].held for _, at, _ in found.given))), (OPENED,))
        at = next(number for number, one in enumerate(arguments) if one is others[0])
        rest = tuple(arguments[at + 1 :])
        if any(ANY in text for text in others[0].texts) and any(
            can_be(text.rpartition("/")[2], shell) for text in others[0].texts for shell in _SHELLS
        ):
            return self.guess(rest, given)
        return either(*(self.program(text, rest, given) for text in sorted(others[0].texts)))

    def for_each(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        """``xargs`` and ``find``, which start a program with words that they read or find."""
        words = [one.text for one in arguments]
        output, marks, appends = NOTHING, ["{}", "{/}", "{//}", "{.}", "{/.}"], True
        if name == "xargs":
            found = options(name, self.shown(arguments))
            marks = [text or "{}" for letter, _, text in found.given if letter in "Ii"]
            if not found.listed or any(ANY in mark for mark in marks) or found.texts("I").count(None):
                raise UnreadableError("an option that is not known")
            appends = not marks or not set("nLl").isdisjoint(found.letters)
            extra = edited(self.descriptor() if "a" in found.letters else given)
            at = found.others[0] if found.others else len(words)
        else:
            extra = either(self.stored(), OPEN)
            starts = [at for at, word in enumerate(words) if word in ("-exec", "-execdir", "-ok", "-okdir", "-x", "-X")]
            at = starts[0] + 1 if starts else len(words)
            output = self.unknown(name, arguments[: at or None], words[:at], NOTHING)
        if at >= len(words):
            return either(edited(given), NOTHING) if name == "xargs" else output
        rest = list(arguments[at:])
        if any(SHELL.fullmatch(word.rpartition("/")[2]) for word in words[at:] if word):
            if any(mark in word and evaluates(word) for word in words[at:] if word for mark in marks or ["{}"]):
                self.expose(extra)
            self.mark("shifts all")
        else:
            rest = [self.filled(one, marks, extra) for one in rest]
        if appends or "shifts all" in self.marks:
            rest.append(Argument(frozenset({ANY}), extra, True))
        result = either(*(self.program(text, rest[1:], NOTHING) for text in sorted(rest[0].texts)))
        return result if name == "xargs" else either(result, output)

    @staticmethod
    def filled(one: Argument, marks: Sequence[str], extra: Held) -> Argument:
        """The word *one* when a program puts a text that holds *extra* in the place of each of the *marks*."""
        if not any(mark in text for mark in marks for text in one.texts):
            return one
        texts = one.texts
        for mark in marks:
            texts = frozenset(text.replace(mark, ANY) for text in texts)
        return Argument(texts, side_by_side([one.held, extra])._replace(names=ALL_NAMES))
