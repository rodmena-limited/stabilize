"""What the builtins of a shell do with their words: the names that they evaluate and the variables that they set."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence

from stabilize.tasks.shell_escapes import decoded_once
from stabilize.tasks.shell_held import (
    ALL_NAMES,
    ANY_SIGN,
    DIGIT,
    NOTHING,
    OPEN,
    Held,
    decoded,
    edited,
    either,
    of_text,
    together,
)
from stabilize.tasks.shell_names import ANY, Argument, can_be, is_known
from stabilize.tasks.shell_parts import LIST, TEXT, Part, UnreadableError, Word, joined
from stabilize.tasks.shell_programs import Programs
from stabilize.tasks.shell_syntax import DECLARING

UNKNOWN = frozenset((
    "alias", "unalias", "enable", "bind", "complete", "compgen", "compopt", "coproc", "select", "vared", "integer",
    "nameref", "float",
))  # fmt: skip
FOREIGN = frozenset((
    "autoload", "bindkey", "chdir", "echotc", "echoti", "emulate", "functions", "getln", "limit", "log", "noglob",
    "private", "pushln", "sched", "setopt", "strftime", "unsetopt", "whence", "where", "zcompile", "zformat", "zle",
    "zmodload", "zparseopts", "zprof", "zpty", "zregexparse", "zsocket", "zstat", "zstyle", "ztcp", "zftp", "print",
    "history", "fc", "-", "nocorrect", "exec", "eval", "trap", "source", ".",
))  # fmt: skip
_DIRECTIVE = re.compile(r"%(?P<form>[-+ #0'*\d.]*)(?:\([^)]*\))?(?P<kind>[A-Za-z%])")
_COMPARES = re.compile(r"!?=|==|=~|[<>]|-(?:eq|ne|lt|le|gt|ge|nt|ot|ef)")
_MAKES_LIST = re.compile(r"\s*\(")
_SETTINGS = frozenset((
    "errexit", "nounset", "pipefail", "xtrace", "noglob", "noclobber", "verbose", "posix", "allexport", "errtrace",
    "functrace", "noexec", "physical", "monitor", "igncr",
))  # fmt: skip


def _options(arguments: Sequence[Argument], flags: str, with_word: str = "") -> tuple[dict[str, Argument | None], int]:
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


def split_assignment(text: str) -> tuple[str, str, str]:
    """The name in ``name=text``, the sign and the text. The subscript of an element belongs to the name."""
    depth = 0
    for at, char in enumerate(text):
        depth += {"[": 1, "]": -1}.get(char, 0)
        if char == "=" and depth <= 0:
            return text[:at], "=", text[at + 1 :]
    return text, "", ""


def names_target(text: str) -> bool:
    """Whether the first word of ``printf`` can be ``-v`` with the name of a variable."""
    tail = text.rpartition(ANY)[2]
    return text.startswith(("-", ANY)) and (re.fullmatch(r"[-\w]*", tail) is not None or tail.endswith("]"))


class Builtins(Programs):
    def declare(self, words: Sequence[Word], *, exported: bool = False) -> None:
        """``declare`` and its relatives. Each word is a name, or a name with a text."""
        letters = ""
        for word in words:
            texts = self.spell(word) if word[0].kind != LIST else frozenset({""})
            if any(text.startswith(("-", "+", ANY)) for text in texts):
                if len(texts) > 1 or ANY in next(iter(texts)):
                    raise UnreadableError("an option of a declaration")
                letters += next(iter(texts))[1:]
        self.export_code(letters, exported=exported)
        if "n" in letters and any(word[0].kind == LIST for word in words):
            raise UnreadableError("a reference to a list")
        for word in words:
            if word[0].kind == LIST:
                self.declare_one(word[0].text, (word[0],), word[0].operator == "+=", letters, exported=exported)
            elif not next(iter(self.spell(word))).startswith(("-", "+")):
                self.declare_word(word, letters, exported=exported)

    def declare_word(self, word: Word, letters: str, *, exported: bool) -> None:
        before = ""
        for number, part in enumerate(word):
            if part.kind != TEXT:
                break
            known = len(before)
            before, sign, behind = split_assignment(before + part.text)
            if sign and len(before) >= known:
                rest = joined([part._replace(text=behind), *word[number + 1 :]])
                more = before.endswith("+")
                return self.declare_one(before.removesuffix("+"), rest, more, letters, exported=exported)
        fields = [one for found in self.fields(word) for one in found]
        held = either(*(one.held for one in fields))
        for text in sorted({text for one in fields for text in one.texts}):
            if not is_known(split_assignment(text)[0]):
                self.expose_name(Argument(frozenset({text}), held))
                continue
            name, sign, behind = split_assignment(text)
            if "[" in name:
                self.expose_name(Argument(frozenset({name}), held))
            rest = (Part(TEXT, behind, True),) if sign else ()
            self.declare_one(name.removesuffix("+"), rest, name.endswith("+"), letters, exported=exported)
            if held.keys and sign:
                self.assign(self.plain_name(name.removesuffix("+")), held, frozenset({behind}))
        return None

    def declare_arguments(self, arguments: Sequence[Argument], given: Held, *, exported: bool = False) -> Held:
        """A declaration behind ``command``, in a list or in a variable. A list has no form there."""
        options = [one for one in arguments if any(text.startswith(("-", "+", ANY)) for text in one.texts)]
        if any(one.text is None for one in options):
            raise UnreadableError("an option of a declaration")
        letters = "".join((one.text or "")[1:] for one in options)
        self.export_code(letters, exported=exported)
        for one in arguments:
            for text in one.texts if one not in options else ():
                name, sign, behind = split_assignment(text)
                if not is_known(name) or "[" in name:
                    self.expose_name(Argument(frozenset({name}), one.held), one.held)
                if is_known(name):
                    word = (Part(TEXT, behind, True),) if sign else ()
                    self.declare_one(name.removesuffix("+"), word, name.endswith("+"), letters, exported=exported)
                    if sign and f"list {self.plain_name(name)}" in self.marks:
                        self.expose(one.held)
                    if sign:
                        self.assign(self.plain_name(name.removesuffix("+")), one.held, frozenset({behind}))
        return self.printed_variables(arguments)

    def export_arguments(self, arguments: Sequence[Argument], given: Held) -> Held:
        return self.declare_arguments(arguments, given, exported=True)

    def export_code(self, letters: str, *, exported: bool) -> None:
        """An exported function: every program finds its code in the environment."""
        if "f" in letters and (exported or "x" in letters):
            self.grow(self.pieces, "exported", self.anything())

    def plain_name(self, name: str) -> str:
        return name.partition("[")[0]

    def declare_one(self, name: str, word: Word, more: bool, letters: str, *, exported: bool) -> None:
        if "[" in name:
            self.expose(of_text(name.partition("[")[2]))
            name = self.plain_name(name)
            self.mark(f"list {name}")
        if "i" in letters or "E" in letters or "F" in letters:
            self.mark(f"integer {name}")
        if "x" in letters or exported:
            self.mark(f"exported {name}")
            self.grow(self.pieces, "exported", self.variables.get(name, NOTHING))
        if not set("luc").isdisjoint(letters):
            self.mark(f"edited {name}")
        if "a" in letters.lower():
            self.mark(f"list {name}")
        if "A" in letters:
            self.mark("keys")
        if "n" in letters:
            return self.refer(name, word)
        if not word:
            return None
        if word[0].kind != LIST and f"list {name}" in self.marks:
            held = self.held(word)
            if any(_MAKES_LIST.match(text) or text.startswith(ANY) for text in self.spell(word)):
                self.expose(held)
        return self.set(name, None, word, more=more)

    def refer(self, name: str, word: Word) -> None:
        texts = self.spell(word) if word else frozenset({ANY})
        target = next(iter(texts))
        if word:
            self.expose_name(Argument(texts, self.held(word)))
        if len(texts) > 1 or not re.fullmatch(r"[A-Za-z_]\w*", target):
            raise UnreadableError("a reference to a name that is not known")
        target = self.references.get(target, target)
        if self.references.get(name) not in (None, target) or target == name:
            raise UnreadableError("two references")
        if name not in self.references:
            self.references[name] = target
            self.changed = True
            self.grow(self.variables, target, self.variables.get(name, NOTHING))

    def printed_variables(self, arguments: Sequence[Argument] = ()) -> Held:
        """What a builtin prints that can show all variables."""
        shows = not arguments or any(ANY in text or re.match("-[a-zA-Z]*[pfF]", text) for text in arguments[0].texts)
        return self.anything() if shows else NOTHING

    def echo(self, arguments: Sequence[Argument], given: Held) -> Held:
        reads_codes = self.sh or self.foreign or "echo reads codes" in self.marks
        at = 0
        for one in arguments:
            if not any(re.fullmatch("-[neE]+", text) or text.startswith(("-" + ANY, ANY)) for text in one.texts):
                break
            reads_codes = reads_codes or any("e" in text or ANY in text for text in one.texts)
            at += one.text is not None
            if one.text is None:
                break
        held = together(*(one.held for one in arguments[at:]))
        texts = [one.text for one in arguments[at:]]
        if len(texts) > 1 and None not in texts and not held.keys:
            self.remember((Part(TEXT, " ".join(text or "" for text in texts), True),))
        return self.with_codes(held, arguments[at:]) if reads_codes else held

    def with_codes(self, held: Held, arguments: Sequence[Argument]) -> Held:
        """What is printed when codes in *arguments* are read. A number that the command counts can complete a code."""
        if "\\" in held.signs and not held.keys and any(one.text is None for one in arguments):
            return self.anything()._replace(hidden=True)
        return decoded(held)

    def printf(self, arguments: Sequence[Argument], given: Held) -> Held:
        everything = together(*(one.held for one in arguments))
        targets: list[Argument] = []
        while arguments and any(ANY in text or text.startswith("-") for text in arguments[0].texts):
            first, text = arguments[0], arguments[0].text
            if text is None or (text.startswith("-v") and first.held.keys):
                if any(names_target(text) for text in first.texts):
                    self.expose(everything)
                break
            if not text.startswith("-v"):
                arguments = arguments[text == "--" :]
                break
            targets += [Argument(frozenset({text[2:]}), first.held)] if text != "-v" else arguments[1:2]
            arguments = arguments[1 + (text == "-v") :]
        held = self.formatted(arguments)
        texts = {arguments[0].text} if len(arguments) == 1 and arguments[0].text else {ANY}
        shown = frozenset(text if text and "%" not in text and "\\" not in text else ANY for text in texts)
        for target in targets:
            for name in self.expose_name(target, held):
                self.assign(name, held, shown)
        return NOTHING if targets else held

    def formatted(self, arguments: Sequence[Argument]) -> Held:
        """What ``printf`` prints for a format and its words."""
        if not arguments:
            return NOTHING
        form, words = arguments[0].text, [one.held for one in arguments[1:]]
        if form is None or arguments[0].held.keys:
            return self.with_codes(edited(together(*(one.held for one in arguments))), arguments)
        kinds = [match["kind"] for match in _DIRECTIVE.finditer(form)]
        rest = _DIRECTIVE.sub("", form) if "T" not in kinds else form
        around = either(*(of_text(text) for text in decoded_once(rest) or [rest]))
        if set(kinds) <= set("diouxXeEfFgGaA%"):
            return around._replace(signs=around.signs | {DIGIT}) if around.names or around.signs - {DIGIT} else NOTHING
        held = together(*words, *(words if len(kinds) > max(len(words), 1) else ()))
        if sum(bool(one.names) for one in words) > 1:
            held = held._replace(names=ALL_NAMES, made=True)
        if "b" in kinds:
            held = self.with_codes(held, arguments[1:])
        if any(re.search(r"[.*]", match["form"]) for match in _DIRECTIVE.finditer(form)) or not set(kinds) <= set(
            "sbd%"
        ):
            held = edited(held)
        if not {"q", "Q"}.isdisjoint(kinds) and held.keys:
            held = held._replace(signs=ANY_SIGN)
        names = ALL_NAMES if held.names and around.names else held.names | around.names
        return either(held, around)._replace(names=names)

    def read_variables(self, arguments: Sequence[Argument], given: Held) -> Held:
        options, at = _options(arguments, "ersE", "adinNptu")
        held = edited(either(given, self.descriptor()) if "u" in options else given)
        names = list(arguments[at:])
        if options.get("a") is not None:
            names.append(options["a"] or arguments[-1])
        for one in names:
            for name in self.expose_name(one, held):
                if options.get("a") is not None:
                    self.mark(f"list {name}")
                self.assign(name, held, frozenset({ANY}))
        if not names:
            self.assign("REPLY", held, frozenset({ANY}))
        return NOTHING

    def read_lines(self, arguments: Sequence[Argument], given: Held) -> Held:
        options, at = _options(arguments, "t", "dnOsuCc")
        if "C" in options:
            raise UnreadableError("code for each line")
        held = edited(either(given, self.descriptor()) if "u" in options else given)
        for name in self.expose_name(arguments[at], held) if at < len(arguments) else ["MAPFILE"]:
            self.mark(f"list {name}")
            self.assign(name, held, frozenset({ANY}))
        return NOTHING

    def getopts(self, arguments: Sequence[Argument], given: Held) -> Held:
        arguments = arguments[_options(arguments, "")[1] :]
        words = edited(together(*(one.held for one in arguments[2:])) if len(arguments) > 2 else self.variable("@"))
        self.assign("OPTARG", words, frozenset({ANY}))
        for name in self.expose_name(arguments[1], words) if len(arguments) > 1 else []:
            self.assign(name, words, frozenset({ANY}))
        return NOTHING

    def let(self, arguments: Sequence[Argument], given: Held) -> Held:
        for one in arguments:
            self.expose(one.held)
        return NOTHING

    def unset(self, arguments: Sequence[Argument], given: Held) -> Held:
        for one in arguments:
            if one.text not in ("-v", "-f", "-n", "--"):
                for name in self.expose_name(one):
                    self.mark(f"unset {name}")
        return NOTHING

    def test_words(self, arguments: Sequence[Argument], given: Held) -> Held:
        """``test`` and ``[``. A word that can be ``-v`` has the name of a variable behind it."""
        everything = together(*(one.held for one in arguments))
        for number, one in enumerate(arguments):
            if one.splits and any("-v" in text or ANY in text for text in one.texts):
                self.expose(everything if one.held.keys else one.held)
            behind = arguments[number + 1] if number + 1 < len(arguments) else None
            if behind is None or (behind.text is not None and _COMPARES.fullmatch(behind.text)):
                continue
            if any(can_be(text, "-v") for text in one.texts):
                before = arguments[number - 1].text if number else None
                if not (before is not None and _COMPARES.fullmatch(before)):
                    self.expose_name(behind)
        return NOTHING

    def wait(self, arguments: Sequence[Argument], given: Held) -> Held:
        options, _ = _options(arguments, "fn", "p")
        target = options.get("p")
        for name in self.expose_name(target) if target is not None else []:
            self.assign(name, NOTHING, frozenset({ANY}))
        return NOTHING

    def set_options(self, arguments: Sequence[Argument], given: Held) -> Held:
        at = 0
        while at < len(arguments):
            text = arguments[at].text
            if text is None and any(ANY in one or one.startswith(("-", "+")) for one in arguments[at].texts):
                raise UnreadableError("an option that is not known")
            if text is None or not re.match(r"[-+][A-Za-z]", text):
                break
            at += 1
            if text[0] == "-" and "a" in text:
                self.mark("all exported")
            if not {"x", "v", "m"}.isdisjoint(text):
                self.mark("traced")
            if "k" in text or (self.foreign and not re.fullmatch(r"[-+][eufxo]+", text)):
                raise UnreadableError("an option of the shell")
            if text.endswith("o") and at < len(arguments):
                if arguments[at].text not in _SETTINGS:
                    raise UnreadableError("an option of the shell")
                if arguments[at].text == "allexport":
                    self.mark("all exported")
                if arguments[at].text in ("xtrace", "verbose", "monitor"):
                    self.mark("traced")
                if arguments[at].text == "posix":
                    self.assign("POSIXLY_CORRECT", NOTHING, frozenset({"y"}))
                at += 1
        if not arguments:
            return self.printed_variables()
        if at < len(arguments):
            ends = arguments[at].text in ("--", "-", "+")
            self.pass_arguments(self.function, tuple(arguments[at + ends :]))
            if arguments[at].text == "+":
                self.pass_arguments(self.function, tuple(arguments[at:]))
        return NOTHING

    def shop_options(self, arguments: Sequence[Argument], given: Held) -> Held:
        for one in arguments:
            if one.text is None:
                raise UnreadableError("an option that is not known")
            if one.text == "xpg_echo":
                self.mark("echo reads codes")
        return NOTHING

    def shift(self, arguments: Sequence[Argument], given: Held) -> Held:
        self.mark(f"shifts {self.function}")
        return NOTHING

    def change_directory(self, arguments: Sequence[Argument], given: Held) -> Held:
        held = either(*(one.held for one in arguments), OPEN)
        for name in ("PWD", "OLDPWD", "DIRSTACK"):
            self.assign(name, held, frozenset({ANY}))
        if held.keys:
            self.grow(self.pieces, "exported", held)
        texts = [text for one in arguments for text in one.texts]
        self.mark(*(f"enters {text}" for text in texts))
        if any("/proc" in text for text in texts):
            raise UnreadableError("the directory of a process")
        is_known = all(text and text != "-" and ANY not in text for text in texts)
        if is_known and "CDPATH" not in {*self.variables, *self.environment}:
            return NOTHING
        return either(held, self.variable("OLDPWD"))

    def push_directory(self, arguments: Sequence[Argument], given: Held) -> Held:
        return either(self.change_directory(arguments, given), self.variable("PWD"))

    def show_directory(self, arguments: Sequence[Argument], given: Held) -> Held:
        return either(self.variable("PWD"), OPEN)

    def remember_program(self, arguments: Sequence[Argument], given: Held) -> Held:
        if any(one.text is None or one.text.startswith("-") for one in arguments[:1]):
            raise UnreadableError("another program for a name")
        return NOTHING

    def nothing(self, arguments: Sequence[Argument], given: Held) -> Held:
        return NOTHING

    def show(self, arguments: Sequence[Argument], given: Held) -> Held:
        return self.printed_variables()

    def evaluate(self, arguments: Sequence[Argument], given: Held) -> Held:
        words = arguments[1:] if arguments and arguments[0].text == "--" else arguments
        return self.code(words) if words else NOTHING

    def trap(self, arguments: Sequence[Argument], given: Held) -> Held:
        words = arguments[1:] if arguments and arguments[0].text == "--" else arguments
        if not words or words[0].text in ("-p", "-l"):
            return self.printed_variables()
        if (len(words) > 1 or words[0].splits) and words[0].text not in ("-", ""):
            self.mark("unordered")
            self.code(words[:1])
        return NOTHING

    def source(self, arguments: Sequence[Argument], given: Held) -> Held:
        self.mark("loaded")
        while arguments and arguments[0].text in ("--", "-p"):
            arguments = arguments[1 + (arguments[0].text == "-p") :]
        return self.run_file(arguments) if arguments else NOTHING

    def execute(self, arguments: Sequence[Argument], given: Held) -> Held:
        options, at = _options(arguments, "cl", "a") if arguments and arguments[0].text is not None else ({}, 0)
        if "a" in options:
            raise UnreadableError("another name for a program")
        output, _ = self.call(tuple(arguments[at:]), given)
        return output

    def command_word(self, arguments: Sequence[Argument], given: Held) -> Held:
        if arguments and arguments[0].text is None:
            return self.execute(arguments, given)
        options, at = _options(arguments, "pvV")
        if "v" in options or "V" in options:
            return together(OPEN, *(one.held for one in arguments[at:]))
        return self.execute(arguments[at:], given)

    def jobs(self, arguments: Sequence[Argument], given: Held) -> Held:
        if any(one.text is None or "x" in one.text for one in arguments[:1]):
            return self.execute(arguments[1:], given)
        return self.printed_variables() if self.values else OPEN

    def show_type(self, arguments: Sequence[Argument], given: Held) -> Held:
        options, at = _options(arguments, "afptP")
        if not {"p", "P", "t"}.isdisjoint(options):
            return together(OPEN, *(one.held for one in arguments[at:]))
        return self.printed_variables()

    def set(self, name: str, index: Word | None, word: Word, *, more: bool = False, exported: bool = False) -> None:
        raise NotImplementedError


_Builtin = Callable[[Builtins, Sequence[Argument], Held], Held]
BUILTINS: dict[str, _Builtin] = {
    **dict.fromkeys(DECLARING, Builtins.declare_arguments), "export": Builtins.export_arguments,
    "echo": Builtins.echo, "printf": Builtins.printf, "read": Builtins.read_variables, "mapfile": Builtins.read_lines,
    "readarray": Builtins.read_lines, "getopts": Builtins.getopts, "let": Builtins.let, "unset": Builtins.unset,
    "test": Builtins.test_words, "[": Builtins.test_words, "wait": Builtins.wait, "set": Builtins.set_options,
    "shopt": Builtins.shop_options, "shift": Builtins.shift, "cd": Builtins.change_directory,
    "pushd": Builtins.push_directory, "popd": Builtins.push_directory, "dirs": Builtins.show_directory,
    "pwd": Builtins.show_directory, "eval": Builtins.evaluate, "trap": Builtins.trap, "source": Builtins.source,
    ".": Builtins.source, "exec": Builtins.execute, "command": Builtins.command_word, "builtin": Builtins.command_word,
    "jobs": Builtins.jobs, "type": Builtins.show_type, "history": Builtins.show, "fc": Builtins.show,
    "caller": Builtins.show, "hash": Builtins.remember_program, "times": Builtins.nothing,
    "bg": Builtins.show, "fg": Builtins.show,
    **dict.fromkeys((":", "true", "false", "exit", "return", "break", "continue", "umask", "ulimit", "kill",
                     "disown", "suspend", "logout", "help"), Builtins.nothing),
}  # fmt: skip
SPECIAL = (
    *DECLARING, *UNKNOWN, *FOREIGN, "read", "mapfile", "readarray", "getopts", "let", "unset", "printf", "test", "[",
    "wait", "eval", "trap", "source", ".", "exec", "command", "builtin", "jobs", "set", "shopt", "bash", "sh", "dash",
    "zsh", "ksh", "busybox", "env", "xargs",
)  # fmt: skip
