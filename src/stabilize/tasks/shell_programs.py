"""What the programs in a shell command do with the texts that they get.

A program can start a shell, write a text into a file, print it, or print a part of it. A program that is not listed
here can do all of that.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_called import names_as_code
from stabilize.tasks.shell_held import (
    ALL_NAMES,
    ANY_SIGN,
    EVERY,
    HIDES,
    NOTHING,
    OPEN,
    Held,
    cut,
    decoded,
    edited,
    either,
    repeated,
    together,
)
from stabilize.tasks.shell_names import ANY, LOADED, Argument, can_be, can_be_file, is_known, reaches
from stabilize.tasks.shell_options import MANY, SYNTAX, Options, options
from stabilize.tasks.shell_outputs import (
    CODES,
    inserted,
    is_simple_sed,
    joins_parts,
    keeps_names,
    own_names,
    prints_digits,
    prints_field,
    reads_codes,
    tells_of_binary_files,
    writes_files,
)
from stabilize.tasks.shell_parts import PROCESS
from stabilize.tasks.shell_shells import (
    CODE_INPUT,
    CODE_OPTION,
    CODE_WORDS,
    COPIES_SHELL,
    OWN_PROGRAM,
    SHELL,
    evaluates,
)
from stabilize.tasks.shell_spelled import PATH
from stabilize.tasks.shell_starters import ASSIGNS, SHELLS, Starters
from stabilize.tasks.shell_texts import OPENED, OWN_FILES, OWN_PROCESS, side_by_side

if TYPE_CHECKING:
    from collections.abc import Sequence

_REACHES_MORE = re.compile(
    r"ENVIRON|PROCINFO|SYMTAB|FUNCTAB|\bARG[VC]|getline|system|FILENAME|\benv\b|\$ENV|\$__|input"
    r"|\bimport\b|\binclude\b|modulemeta|print[\s\S]*[|>]"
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
        (r"[ef]?grep", r"GREP_.*", r"grep"),
        (r"zgrep", r"GREP.*", r"[ef]?grep|sed|gzip|zcat"),
        (r"zcat", r"GZIP", r"gzip"),
    )
}
_IN_OPTION = re.compile(r"\A(?:--[\w-]+=|-\w*?[oO](?=.))")
_WRAPPERS = ("env", "timeout", "nice", "nohup", "stdbuf", "setsid", "busybox", "toybox", "sudo", "doas", "time",
             "ionice", "chronic")  # fmt: skip
_WHOLE = ("cat", "tee", "tac", "head", "tail", "sort", "uniq", "nl", "sponge", "grep", "egrep", "fgrep", "zcat",
          "column", "cut")  # fmt: skip
_EDITORS = ("sed", "gsed", "tr", "awk", "gawk", "mawk", "nawk", "rev", "fold", "fmt", "paste", "expand", "unexpand",
            "join", "comm", "strings", "jq", "wc")  # fmt: skip
_PRINTS_MORE = ("awk", "gawk", "mawk", "nawk", "jq", "strings")
_INSERTS = {"nl": "sd", "column": "o", "cut": "O"}
_OF_WORDS = frozenset((
    "basename", "dirname", "realpath", "expr", "seq", "date", "hostname", "whoami", "uname", "mktemp", "nproc", "id",
    "tty", "arch", "uuidgen", "sleep", "kill", "getconf", "groups", "logname", "uptime", "which", "true", "false",
    "pidof", "pgrep", "stat", "printf", "echo", "test", "[", "mkdir", "rmdir", "rm", "chmod", "chown", "sync",
))  # fmt: skip
_TELLS_NAMES = ("grep", "egrep", "fgrep", "head", "tail", "strings", "zcat")
_SILENT_OPTIONS = {
    "mkdir": r"-[pm]+[0-7]*", "rmdir": "-p", "rm": "-[rRfdiI]+", "chmod": r"-[Rf]+|-[rwxst]+", "chown": "-[Rhf]+",
    "sleep": "(?!)", "sync": "-[df]", "true": "(?!)", "false": "(?!)", "test": r"-\w+", "[": r"-\w+",
    "kill": r"-\d+|-(?:SIG)?(?:HUP|INT|QUIT|KILL|USR[12]|TERM|STOP|CONT)|-s",
}  # fmt: skip
_COPIES = frozenset(("cp", "mv", "ln", "install", "dd", "rsync", "split", "patch"))
_SHOWS_PROCESSES = frozenset((
    "ps", "pstree", "top", "htop", "btop", "atop", "glances", "procs", "lsof", "lsns", "fuser", "w", "systemctl",
    "pmap", "pidstat", "systemd-cgls", "strace", "ltrace", "gdb", "smem", "iotop", "ss", "netstat", "journalctl",
    "loginctl", "ausearch", "lastcomm", "jps", "jcmd",
))  # fmt: skip
_PLACE = re.compile(r"(?:-[^/]*)?(/[\s\S]*)")
_ONE_LINE = ("cat", "tee", "tac", "sort", "uniq", "sponge", "zcat")
_LISTED = sorted({*_WRAPPERS, *_WHOLE, *_EDITORS, *_OF_WORDS, *_COPIES, "git", "curl", "xargs", "find"} - {"["})
_NAMES_LISTED = re.compile(rf"(?:(?<![\w./-])|(?<=-\w))(?:[\w.-]*/)*(?:{'|'.join(_LISTED)})(?![\w.-])")


class Programs(Starters):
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
        if ANY in base and any(can_be(base, shell) for shell in (*SHELLS, "env", "xargs")):
            return self.guess(tuple(arguments), given)
        if SHELL.fullmatch(base) or OWN_PROGRAM.fullmatch(name):
            return self.shell(base if base != "exe" else "bash", arguments, given)
        if self.can_be_written([name], runs=True) and ("/" in name or self.is_own(name)):
            return either(self.run_file([Argument(frozenset({name})), *arguments]), self.anything())
        if base in _WRAPPERS:
            return self.wrapped(base, arguments, given)
        if base in ("xargs", "find", "fd"):
            return self.for_each(base, arguments, given)
        if any(OWN_PROCESS.search(text) for one in arguments for text in one.texts):
            self.mark("descriptors", "copies a shell")
            self.store(self.anything(), (OPENED,))
            return self.anything()
        if base in _SHOWS_PROCESSES:
            self.started(arguments, given)
            self.unknown(name, arguments, words, given)
            return self.anything()
        if base in CODE_OPTION | CODE_WORDS | CODE_INPUT:
            self.run_words(base, arguments, given)
        started, shown = self.started(arguments, given), self.shown(arguments)
        if base in SYNTAX and not options(base, shown).certain:
            started = either(started, self.unknown(name, arguments, words, given))
        if own_names(base, shown):
            started = either(started, Held(names=own_names(base, shown)))
        if tells_of_binary_files(base, shown):
            started = either(started, *(arguments[at].held for at in options(base, shown).others))
        if prints_digits(base, shown):
            if writes_files(base, shown):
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
        if made and (places or any(f"{place.rstrip('/')}/" not in _PLACES for place in given)):
            return True
        used += [mark.removeprefix("enters ") for mark in self.marks if mark.startswith("enters ")]
        return bool(made) and any(reaches(one, place) for one in used for place in given)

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
            names = [text.rpartition("/")[2] for text in one.texts if not ASSIGNS.match(text)]
            behind = arguments[number + 1 :]
            is_open = any(ANY in name and any(can_be(name, shell) for shell in SHELLS) for name in names)
            if is_open and any(re.fullmatch(r"-\w*c", word.text or "") for word in behind):
                return self.guess(tuple(behind), given)
            if any(SHELL.fullmatch(name) for name in names):
                for before in arguments[:number]:
                    self.set_for_program(before, always=False)
                found += [self.shell(name, behind, given) for name in names if SHELL.fullmatch(name)]
                break
        return either(*found)

    def printed_by(self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held) -> Held:
        held = together(*(one.held for one in arguments))
        if name in ("mkdir", "mktemp"):
            self.name_file(held)
        if name in _SILENT_OPTIONS:
            can_be_option = [text for one in arguments for text in one.texts if text.startswith(("-", ANY))]
            tells = not all(text == "--" or re.fullmatch(_SILENT_OPTIONS[name], text) for text in can_be_option)
            return edited(either(held, self.file_names(), OPEN)) if tells else NOTHING
        if name in _OF_WORDS:
            if name == "pgrep" and not prints_digits(name, self.shown(arguments)):
                return self.anything()
            if name in SYNTAX and not options(name, self.shown(arguments)).listed:
                return self.unknown(name, arguments, words, given)
            held = either(held, self.pieces.get("exported", NOTHING))
            if name in ("realpath", "stat"):
                held = either(held, self.variable("PWD"), self.file_names())
            if name in ("basename", "dirname", "realpath", "which", "stat", "uname", "hostname", "mktemp"):
                return either(edited(held), OPEN)
            return either(decoded(edited(held)), OPEN)
        if name in _WHOLE:
            found = options(name, self.shown(arguments))
            return self.whole(name, arguments, words, given, found)
        if name in _EDITORS:
            found = options(name, self.shown(arguments))
            return self.edit(name, arguments, words, given, found)
        if name in _COPIES:
            self.copy(arguments, given)
        if name == "split":
            self.mark(*(f"file {text}{ANY}" for one in arguments[-1:] for text in one.texts))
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
            held += [edited(self.file_names()), Held(open=True, names=ALL_NAMES), self.stored(), given]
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
            self.name_file(together(*(arguments[at].held for at in found.others)))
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
        if name == "tac":
            held = edited(held)
        own = [arguments[at].held for letter, at, _ in found.given if letter in _INSERTS.get(name, "")]
        if own:
            held = side_by_side([edited(held), *map(edited, own)])
        if name == "cat" and letters - set("nbsu"):
            return edited(held)._replace(signs=ANY_SIGN, open=True, names=ALL_NAMES)
        if name == "cut" and not prints_field(name, self.shown(arguments)):
            return self.in_parts(name, arguments, edited(held))
        cuts = (
            (name == "cut" and not keeps_names(self.shown(arguments)))
            or (is_grep and "o" in letters)
            or (name in ("head", "tail") and "c" in letters)
        )
        if cuts or name in ("nl", "column"):
            held = held._replace(names=ALL_NAMES if held.names or held.open else held.names)
        if name in ("nl", "column") or (not found.certain and name not in _ONE_LINE and not is_grep):
            held = either(edited(held), inserted(name, words))
        return self.in_parts(name, arguments, cut(held)) if cuts or is_grep or name in ("head", "tail") else held

    def edit(
        self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held, found: Options
    ) -> Held:
        """The programs that change the text of their input."""
        has_code = name in ("sed", "gsed", "awk", "gawk", "mawk", "nawk", "jq")
        keeps_old = name in ("sed", "gsed") and (not found.certain or any(found.texts("i")))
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
        own = repeated(own)
        if name in ("rev", "wc", "comm"):
            own = NOTHING
        if prints_field(name, self.shown(arguments)):
            return cut(held)
        code = "\n".join(text or "$ENV" for text in codes)
        if (name in ("sed", "gsed") and not is_simple_sed(code)) or (
            _REACHES_MORE.search(code) or ("awk" in name and "@" in code)
        ):
            held = either(held, self.unknown(name, arguments, words, given), Held(open=True, names=ALL_NAMES))
        simple = name == "jq" and re.fullmatch(r"[\w.\[\]\s|\"?-]*", code)
        text = decoded(held) if name == "jq" else held
        text = text if simple else edited(text)
        if by_words.keys:
            text = together(text, decoded(edited(by_words._replace(signs=NOTHING.signs, names=NOTHING.names))))
        signs = own.signs if name != "jq" or not simple else NOTHING.signs
        result = text._replace(
            signs=text.signs | signs,
            names=text.names | own.names,
            open=text.open or own.open or name in _PRINTS_MORE,
            hidden=text.hidden or own.hidden,
            made=text.made or bool(own.names),
        )
        result = self.in_parts(name, arguments, result, of_part=held.cut)
        if name in ("sed", "gsed") and "i" in found.letters:
            self.write(result, arguments)
        return result

    def in_parts(self, name: str, arguments: Sequence[Argument], held: Held, *, of_part: bool = False) -> Held:
        """*held* when a program can put parts of its input beside each other."""
        joins = held.open and joins_parts(name, self.shown(arguments), of_part=of_part)
        return held._replace(cut=True, joined=True) if joins else held

    def unknown(self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held) -> Held:
        """A program that can read every file, keep what it gets, and print any part of it."""
        own = together(*(one.held for one in arguments), given if given != OPEN else NOTHING)
        exported = self.pieces.get("exported", NOTHING)
        held = together(own, self.stored(), exported)
        if any(COPIES_SHELL.search(text) for one in arguments for text in one.texts):
            self.mark("copies a shell")
        self.copy_shell(arguments)
        if name.rpartition("/")[2] not in _LISTED:
            self.run_behind(arguments, given)
        self.expose_elsewhere(name, arguments, either(own, self.stored()), given)
        if own.keys or exported.keys:
            self.store(edited(together(own, exported)))
        self.mark("moves")
        self.name_file(Held(names=own.names))
        extra = self.inserted(name, arguments)
        words_held = [] if name in _COPIES else [one.held for one in arguments]
        code = names_as_code(either(*words_held, *self.written(), NOTHING if given.open and given.keys else given))
        if (CODES.fullmatch(name) and self.written()) or not code.isdisjoint((EVERY, *self.variables)):
            texts = [one for word in words for one in re.findall(r"[\w./-]+", word or "")]
            self.mark(*(f"file {file}" for text in texts for file in {text, text.rpartition(".")[0] or text}))
        texts = [text for one in arguments for text in one.texts]
        self.mark(*(f"made {listed}" for text in texts for listed in _NAMES_LISTED.findall(text)))
        places = [match[1] for text in texts if is_known(text) and (match := _PLACE.match(text))]
        self.mark(*(f"enters {place}" for place in places))
        names = ALL_NAMES if given.names else held.names | extra.names | self.file_names().names | {"_"}
        made = bool(given.names) or CODES.fullmatch(name) is not None
        made = made or any(word and " " in word and evaluates(word) for word in words)
        joined = joins_parts(name, self.shown(arguments), of_part=False) and name not in SYNTAX
        is_cut = own.open or joined or name == "dd"
        if not held.keys:
            return Held(signs=extra.signs, open=True, names=names, made=made, cut=is_cut, joined=joined)
        hidden = held.hidden or extra.hidden
        if CODES.fullmatch(name) and not hidden:
            hidden = HIDES.search("\n".join([*self.seen, *given.names])) is not None
        return decoded(edited(held), web=True)._replace(
            signs=extra.signs, open=True, names=names, hidden=hidden, made=made or own.made, cut=is_cut, joined=joined
        )

    @staticmethod
    def inserted(name: str, arguments: Sequence[Argument]) -> Held:
        """The texts of the command that a program can put into its output."""
        unknown = either(*(one.held for one in arguments if one.text is None))
        own = either(inserted(name, [one.text for one in arguments]), Held(signs=unknown.signs, names=unknown.names))
        return own._replace(signs=ANY_SIGN, open=True, names=ALL_NAMES) if "\\" in unknown.signs else own

    def copy_shell(self, arguments: Sequence[Argument]) -> None:
        """A program that is not known can copy the shell in one of its words into a file that another word names."""
        for at, one in enumerate(arguments):
            behind = [text for other in arguments[at + 1 :] for text in other.texts]
            if not any("/" in text and self.is_shell(text) for text in one.texts) or not behind or behind[0][:1] == "-":
                continue
            others = [text for other in (*arguments[:at], *arguments[at + 1 :]) for text in other.texts]
            self.mark(*(f"can be a shell {text}" for text in others if is_known(text) and text[:1] != "-"))
            if not all(map(is_known, behind)):
                self.mark("copies a shell")

    def is_shell(self, file: str) -> bool:
        """Whether *file* is a shell, or can be a copy of one."""
        last = file.rpartition("/")[2]
        return SHELL.fullmatch(last) is not None or OWN_PROGRAM.fullmatch(file) is not None or self.can_be_shell(file)

    def copy(self, arguments: Sequence[Argument], given: Held = NOTHING) -> None:
        """A program that writes a file from another or from *given*. A name can be one with a text of the command."""
        texts = [text.rpartition("=")[2] for one in arguments for text in one.texts if not text.startswith("-")]
        self.mark("copies", *(f"made {text}" for text in texts))
        known = [text for text in texts if is_known(text)]
        if any(SHELL.fullmatch(text.rpartition("/")[2]) or OWN_PROGRAM.fullmatch(text) for text in texts):
            self.mark("copies a shell")
        elif len(known) < len(texts) or any(map(self.can_be_shell, known)):
            self.mark(*(f"can be a shell {text}" for text in known))
            if not known or (len(known) < len(texts) and any(map(self.can_be_shell, known[:-1]))):
                self.mark("copies a shell")
        is_own = bool(self.stores) and any(self.can_be_written(one.texts, runs=True) for one in arguments)
        if is_own or names_as_code(given):
            self.mark(*(f"file {text}" for text in texts))

    def write(self, held: Held, arguments: Sequence[Argument]) -> None:
        """A program that writes *held* into a file that one of its words names."""
        self.copy(arguments)
        words = {text for one in arguments for text in one.texts}
        files = words | {_IN_OPTION.sub("", text) for text in words}
        self.mark(*(f"file {file}" for file in files))
        self.name_file(together(*(one.held for one in arguments)))
        self.store(held, files)
