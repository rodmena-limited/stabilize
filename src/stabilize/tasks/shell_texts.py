"""Follows what the variables, files and words of a shell command can hold.

``Texts`` keeps two things for each variable: a ``Held``, which says where its text can come from, and the texts that
the command itself gives to it, which tell which program a word such as ``$tool`` starts. Both only grow, and the
commands are read again until nothing changes.
"""

from __future__ import annotations

import re
from itertools import pairwise, takewhile
from typing import TYPE_CHECKING

from stabilize.tasks.shell_held import (
    ALL_NAMES,
    ANY_SIGN,
    DIGIT,
    EVERY,
    NOTHING,
    OPEN,
    Held,
    cut,
    decoded,
    edited,
    either,
    of_text,
    repeated,
    risky_names,
    together,
)
from stabilize.tasks.shell_names import ANY, Argument, can_be_file, is_known
from stabilize.tasks.shell_parts import (
    ARITHMETIC,
    CODE,
    LIST,
    PROCESS,
    TEXT,
    VALUE,
    VARIABLE,
    Part,
    Script,
    UnreadableError,
    Word,
    constant,
)
from stabilize.tasks.shell_spelled import (
    BRACES,
    INTEGERS,
    LATEST,
    MOST_LISTS,
    NUMBERS,
    PATH,
    POSITIONAL,
    SET_BY_SHELL,
    SHOWS_ALL,
    WILDCARD,
    Spelled,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

NAMES, OPENED = "\0names", "\0opened"
COMMANDS = ("LESSOPEN", "LESSCLOSE", "PAGER", "MANPAGER", "GIT_PAGER", "EDITOR", "GIT_EDITOR", "VISUAL",
            "GIT_SSH_COMMAND", "GIT_EXTERNAL_DIFF", "RSYNC_RSH", "MAKEFLAGS", "FZF_DEFAULT_COMMAND")  # fmt: skip
PROMPTS = ("PS0", "PS1", "PS2", "PS4", "BASH_ENV", "ENV", "MAILPATH", "PROMPT_COMMAND")
_ENDS_IN_NAME = re.compile(r"[A-Za-z_]\w*\Z")
_STARTS_IN_NAME = re.compile(r"\w")
_KEEPS_DIGITS = re.compile(r"\[[!^](?:0-9|\[:digit:\])[.,-]?\]")
_TAKES_ONE_SIGN = re.compile(r"[\s\S]|\\[\s\S]|\[[\s,.'\"]+\]")
OWN_PROCESS = re.compile(r"/proc/(?:self|thread-self|[^a-z]|\Z)|/dev/fd")
OWN_FILES = re.compile(r"/proc/|/dev/(?:fd|std)")
_INPUT = frozenset(("/dev/stdin", "/dev/fd/0", "/proc/self/fd/0"))


def side_by_side(held: Sequence[Held]) -> Held:
    """What a text holds that is made of several texts. A name can stand in two of them."""
    result = together(*held)
    return result._replace(names=ALL_NAMES) if sum(bool(one.names) for one in held) > 1 else result


def goes_on(name: str, begins: Iterable[str]) -> bool:
    """Whether a digit stands in *name* behind one of the names *begins*."""
    return any(name.startswith(one) and name[len(one) : len(one) + 1].isdigit() for one in begins)


class Texts(Spelled):
    def anything(self) -> Held:
        """What a text can hold that shows the command itself."""
        return Held(frozenset(self.values), True, True, ANY_SIGN, True, ALL_NAMES)

    def variable(self, name: str) -> Held:
        """What a variable holds. Code from a file or a pipe can give each text of that code to any variable."""
        loaded = self.pieces.get("loaded", NOTHING)
        held = self.own_variable(self.references.get(name, name))
        return either(held, loaded) if loaded.keys and name not in NUMBERS else held

    def latest(self) -> Iterable[Held]:
        """What ``$_`` can hold: a word of the command before, or of any command where the order is not known.

        The last words of a command can become no words at all, so each of its words can be the last one.
        """
        words = self.last if self.recent is None or "unordered" in self.marks else self.recent
        return [*words, self.variables.get("_", NOTHING), of_text(self.environment.get("_", ""))]

    def own_variable(self, name: str) -> Held:
        if POSITIONAL.fullmatch(name):
            return self.positional(name)
        if name == "_":
            return either(OPEN, *self.latest())
        if name in SHOWS_ALL:
            return self.anything()
        if name in NUMBERS and name not in self.variables:
            return of_text(self.environment.get(name, ""))
        is_open = "loaded" in self.marks and name not in self.variables and name not in self.environment
        found = OPEN if is_open or SET_BY_SHELL.fullmatch(name) else NOTHING
        return either(found, self.variables.get(name, NOTHING), of_text(self.environment.get(name, "")))

    def positional(self, name: str) -> Held:
        """What ``$1`` and so on hold, and ``$@``."""
        held = self.pieces.get(f"arguments {self.function}", NOTHING)
        if name == "0":
            return either(held, self.pieces.get("own name", NOTHING), OPEN)
        calls = self.calls.get(self.function, [])
        if name in "@*" or self.shifts() or any(one.splits for call in calls for one in call):
            return repeated(edited(held)) if name in "@*" else held
        return either(*(call[int(name) - 1].held for call in calls if int(name) <= len(call)))

    def expose(self, held: Held) -> None:
        """The shell evaluates a text that holds *held*, and with it each variable that the text names."""
        seen: set[str] = set()
        waiting, named = [held], [held]
        while waiting:
            one = waiting.pop()
            if one.keys:
                self.exposed.append(one._replace(signs=ANY_SIGN) if one.built and one in named else one)
            one = one._replace(signs=ANY_SIGN) if one.joined else one
            named += [self.variable(name) for name in one.names if one in named and name in self.variables]
            names: Iterable[str] = one.names
            if one.loose or one is not held:
                names = [*names, *(name for name in self.variables if goes_on(name, one.names))]
            if one.keys or EVERY in one.names:
                names = [*self.variables, "@", "_"]
            elif one.open:
                names = [*self.variables, *one.names]
            elif not one.signs.isdisjoint("$`"):
                names = [*names, "@"]
            if not one.signs.isdisjoint("$`") and "" not in seen:
                seen.add("")
                waiting.append(self.kept(apart=False))
            elif one.open and one.names and " " not in seen:
                seen.add(" ")
                waiting.append(self.pieces.get("kept", NOTHING))
            self.mark(*(f"counted {name}" for name in one.names))
            for name in names:
                if name not in seen:
                    seen.add(name)
                    waiting += self.latest() if name == "_" and name not in self.references else [self.variable(name)]

    def expose_name(self, argument: Argument, given: Held | None = None) -> list[str]:
        """The names of variables that *argument* can be. The subscript of an element is evaluated.

        *given* is what the variable gets. It cannot hold a value when the name is not known.
        """
        names = []
        if argument.held.keys and not argument.texts.isdisjoint(risky_names(self.environment)):
            raise UnreadableError("a name from a value")
        for text in argument.texts:
            if not is_known(text):
                self.expose(argument.held)
                if argument.held.keys or (given is not None and given.keys):
                    raise UnreadableError("a name from a value")
                self.mark("loaded own", "named any")
            elif "[" in text:
                self.expose(either(of_text(text.partition("[")[2]), argument.held._replace(names=frozenset())))
                self.add_key(text.partition("[")[0], argument.held)
                names.append(text.partition("[")[0])
            else:
                names.append(text)
        return names

    def store(self, held: Held, files: Iterable[str] = (ANY,)) -> None:
        """A text that holds *held* goes into one of *files*, or to a program that can keep it."""
        if held == NOTHING:
            return
        for file in files:
            place = file, -1 if self.anytime or "unordered" in self.marks else self.time
            old = self.stores.get(place, NOTHING)
            again = bool(held.keys) and old not in (NOTHING, held)
            many = self.fixed or not old.names <= held.names
            new = either(old, repeated(held) if many else held._replace(edited=held.edited or again))
            if new != old:
                self.stores[place] = new
                self.changed = True

    def stored(self, files: Iterable[str] | None = None) -> Held:
        """What one of *files* can hold, or any file. An earlier run of the same command can have written it."""
        if files is None or not self.marks.isdisjoint(("moves", "copies")):
            return side_by_side(list(self.stores.values()))
        opened = [OPENED] if "descriptors" in self.marks else []
        return side_by_side(
            [
                held
                for (one, _), held in self.stores.items()
                if one in opened or (one[:1] != "\0" and any(can_be_file(f, one) for f in files))
            ]
        )

    def name_file(self, held: Held) -> None:
        """The command makes a file, and the name of the file holds *held*."""
        self.store(edited(held) if held.keys else NOTHING, (NAMES,))
        self.grow(self.pieces, "files", Held(names=held.names))

    def kept(self, *, apart: bool) -> Held:
        """What the command keeps in files, in functions and traps, or with *apart* what another process can find."""
        inside = self.pieces.get("exported" if apart else "kept", NOTHING)
        return either(inside, *self.stores.values(), self.file_names())

    def file_names(self) -> Held:
        """What the names of files can hold. A program that is not known can create any file."""
        named = self.pieces.get("files", NOTHING)
        return either(named, *(held for (one, _), held in self.stores.items() if one in (NAMES, ANY)))

    def file(self, texts: frozenset[str]) -> Held:
        """What a file holds whose name is one of *texts*."""
        if texts == {"/dev/null"}:
            return NOTHING
        if not texts.isdisjoint(_INPUT):
            others = texts - _INPUT
            return either(self.input, self.file(others)) if others else self.input
        if any(OWN_PROCESS.search(text) for text in texts):
            return self.anything()
        elsewhere = OPEN if "moves" not in self.marks else OPEN._replace(names=frozenset("_"))
        if not self.can_be_written(texts):
            return elsewhere
        return either(self.stored(texts), elsewhere)

    def opened(self) -> Held:
        """What the command writes to descriptors such as 3, which can lead to any output."""
        found = [held for (one, _), held in self.stores.items() if one == OPENED]
        return side_by_side(found) if "descriptors" in self.marks else NOTHING

    def descriptor(self) -> Held:
        """What a file holds that is open under a number."""
        return either(self.stored(), OPEN)

    def run_file(self, arguments: Sequence[Argument]) -> Held:
        raise NotImplementedError

    def can_be_written(self, texts: Iterable[str], *, runs: bool = False) -> bool:
        """Whether the command itself can write a file whose name is one of *texts*.

        A program that is not known can copy a text into another file. With *runs* it does not write commands.
        """
        if "moves" in self.marks and not runs:
            return bool(self.stores)
        written = [mark.removeprefix("file ") for mark in self.marks if mark.startswith("file ")]
        return any(can_be_file(text, other) for text in texts for other in written)

    def assign(self, name: str, held: Held, texts: frozenset[str], *, more: bool = False, listed: bool = False) -> None:
        """Give a text to the variable *name*. Without *listed* it can also be an element of a list."""
        name = self.references.get(name, name)
        if name in self.lists and not listed:
            self.keep_list(name, (Argument(frozenset({ANY}), held, True),))
        if name in INTEGERS or f"integer {name}" in self.marks or name in COMMANDS:
            self.expose(held)
        if name == "BASH_REMATCH":
            self.mark("text in a match")
        if name == "BASH_ARGV0":
            self.grow(self.pieces, "own name", held)
        if name == "BASH_XTRACEFD":
            self.mark("traces")
        if name in PROMPTS:
            self.prompt(held, texts, always=name != "ENV")
            if name.endswith("ENV") and self.can_be_written(texts, runs=True):
                self.run_file([Argument(texts, held)])
        if name == "IFS":
            for text in texts:
                self.mark(f"separator {text}")
        if name == "PATH":
            before = self.spelled.get(name, frozenset()) | {self.environment.get(name, PATH)} if more else {""}
            texts = frozenset(":".join(dict.fromkeys((one + text).split(":"))) for one in before for text in texts)
        if more:
            held = side_by_side([self.variables.get(name, NOTHING), held])
        if more and name != "PATH":
            texts = frozenset()
            self.mark(f"longer {name}")
        if f"edited {name}" in self.marks:
            held = edited(held)
        self.grow(self.variables, name, held)
        if name in self.environment or f"exported {name}" in self.marks or "all exported" in self.marks:
            self.grow(self.pieces, "exported", held)
        found = self.with_texts(name, texts)
        if found != self.spelled.get(name, frozenset()):
            self.spelled[name] = found
            self.changed = True

    def keep_list(self, name: str, words: tuple[Argument, ...]) -> None:
        """The variable *name* can be the list *words*. Of too many lists only the words stay that all begin with."""
        lists, time = self.lists.setdefault(name, {}), LATEST if self.anytime else self.time
        known = [one for found in lists.values() for one in found]
        many = f"many lists {name}" in self.marks
        if not many and len(known) < MOST_LISTS:
            if words not in lists.setdefault(time, []):
                lists[time].append(words)
                self.changed = True
            return
        self.mark(f"many lists {name}")
        full = [one for one in (*known, words) if one]
        same = takewhile(lambda at: not at[0].splits and all(one == at[0] for one in at), zip(*full, strict=False))
        begins = [at[0] for at in same]
        rest = Argument(frozenset({ANY}), either(*(item.held for one in full for item in one)), True)
        found = {0: [*([()] if () in (*known, words) else []), (*begins, rest)]}
        if found != lists:
            self.lists[name] = found
            self.changed = True

    def prompt(self, held: Held, texts: frozenset[str], *, always: bool = True) -> None:
        """The shell expands a text that holds *held* as a whole. A name in it counts only behind a dollar sign."""
        if held.keys or any(ANY in text for text in texts):
            if held.keys and not held.open and held.signs.isdisjoint("$`\\"):
                self.exposed.append(held)
            elif held.keys or always:
                self.expose(held)
                self.run_unknown(held, apart=False)
        else:
            anytime, self.anytime = self.anytime, True
            for text in texts:
                self.held(self.document(text))
            self.anytime = anytime

    def run_unknown(self, held: Held, *, apart: bool) -> Held:
        raise NotImplementedError

    def document(self, text: str) -> Word:
        raise NotImplementedError

    def run(self, script: Script, given: Held) -> tuple[Held, Held]:
        raise NotImplementedError

    def held(self, word: Word, *, splits: bool = False) -> Held:
        """What *word* holds. With *splits* the shell takes its unquoted expansions apart."""
        found = []
        for part in word:
            held = self.part(part)
            held = held._replace(loose=part.kind != TEXT and bool(held.names))
            found.append(self.taken_apart(held) if splits and not part.quoted and part.kind != TEXT else held)
        result = together(*found)
        plain = "".join(part.text if part.kind == TEXT and not part.quoted else "x" for part in word)
        if result.keys and any(part.kind != TEXT and not held.keys for part, held in zip(word, found, strict=True)):
            result = result._replace(signs=result.signs | {DIGIT})
        if any(self.make_a_name(*pair) for pair in pairwise(zip(word, found, strict=True))):
            result = result._replace(names=ALL_NAMES)
        if splits and WILDCARD.search(plain) and plain != "[":
            result = either(result, self.file_names(), Held(open=True, names=ALL_NAMES))
        if BRACES.search(plain):
            result = edited(result)._replace(open=True, names=ALL_NAMES)
            result = result._replace(signs=ANY_SIGN if ".." in plain else result.signs)
        if plain.startswith("~"):
            result = either(result, OPEN, *(self.variable(name) for name in ("HOME", "PWD", "OLDPWD")))
        return result

    def separators(self) -> list[str]:
        """What the command gives to ``IFS``."""
        return [mark.partition(" ")[2] for mark in self.marks if mark.startswith("separator ")]

    def taken_apart(self, held: Held) -> Held:
        """*held* when the shell splits it into words. Blanks leave each name in it as it is."""
        found = edited(held)
        is_split = self.separators() or not self.marks.isdisjoint(("loaded", "loaded own"))
        return found if is_split else found._replace(names=held.names, made=held.made)

    @staticmethod
    def make_a_name(left: tuple[Part, Held], right: tuple[Part, Held]) -> bool:
        """Whether two parts side by side can be one name."""
        (one, before), (other, _) = left, right
        starts = _ENDS_IN_NAME.search(one.text) is not None if one.kind == TEXT else before.open or bool(before.names)
        return starts and (other.kind != TEXT or _STARTS_IN_NAME.match(other.text) is not None)

    def part(self, part: Part) -> Held:
        if part.kind == TEXT:
            return of_text(part.text)
        if part.kind == VALUE:
            return Held(frozenset({part.text}))
        if part.kind == CODE:
            return self.pieces.get(part.text, NOTHING)
        if part.kind == VARIABLE:
            return self.parameter(part)
        if part.kind == ARITHMETIC:
            self.expose(self.held(part.word))
            return NOTHING
        if part.kind == LIST:
            raise UnreadableError("a list in a word")
        given = self.input
        if part.operator == ">":
            given = either(self.pieces.get("fed", NOTHING), self.stored(), self.opened())
        if part.kind == PROCESS:
            self.mark("unordered")
        captured, self.captured = self.captured, True
        recent = self.recent
        output, _ = self.run(part.script, given)
        self.captured, self.recent = captured, recent
        return output

    def parameter(self, part: Part) -> Held:
        """What ``$name`` or ``${...}`` becomes."""
        operator = part.operator
        if part.key is not None and constant(part.key) not in ("@", "*"):
            self.expose(self.held(part.key))
        held = self.variable(part.text)
        if operator == "length" or (part.text == "BASH_REMATCH" and self.holds_digits(part)):
            return NOTHING
        if operator == "names":
            return Held(open=True, names=ALL_NAMES)
        if operator == "keys":
            if part.text in SHOWS_ALL:
                return self.anything()
            return self.keys(part.text) if self.has_text_keys() else NOTHING
        if operator == "indirect":
            return self.indirect(part.text, held)
        if operator == ":":
            self.expose(self.held(part.word))
            self.expose(self.held(part.other))
            return edited(either(held, self.positional("0")) if part.text in ("@", "*") else held)
        if operator.startswith("@"):
            return self.transformed(operator[1], held, self.spell_variable(part.text))
        word = self.held(part.word)
        if operator in (":?", "?"):
            self.grow(self.pieces, "message", word)
        if operator in (":-", "-", ":?", "?"):
            return either(held, word)
        if operator in (":=", "="):
            self.assign(part.text, word, self.spell(part.word))
            return either(held, word)
        if operator in (":+", "+"):
            return word
        if operator in ("/", "//"):
            is_pattern = not any(one.quoted for one in part.word)
            if (
                operator == "//"
                and not part.other
                and is_pattern
                and _KEEPS_DIGITS.fullmatch(constant(part.word) or "")
            ):
                return NOTHING
            pattern = constant(part.word)
            if self.is_without(held, pattern):
                return held
            result = edited(together(cut(held), self.held(part.other)))
            is_long = held.cut or (operator == "//" and not _TAKES_ONE_SIGN.fullmatch(pattern or ""))
            return result._replace(joined=result.joined or (held.open and is_long))
        if operator:
            return edited(held)
        is_list = part.key is not None and constant(part.key) in ("@", "*")
        return repeated(edited(held)) if is_list else held

    def is_without(self, held: Held, sign: str | None) -> bool:
        """Whether a text that holds *held* does not have the character *sign* in it."""
        if held.open or held.decoded or sign is None or len(sign) != 1 or sign not in "%&":
            return False
        return sign not in held.signs and not any(sign in self.values[key] for key in held.keys)

    def keys(self, name: str) -> Held:
        """What the keys of a list hold."""
        name = self.references.get(name, name)
        others = NOTHING if self.marks.isdisjoint(("loaded", "loaded own")) else OPEN
        held = either(self.pieces.get(f"keys {name}", NOTHING), self.pieces.get("loaded", NOTHING), others)
        return edited(held) if any(mark.startswith("separator ") for mark in self.marks) else held

    def add_key(self, name: str, held: Held) -> None:
        """A list gets an element whose key holds *held*."""
        self.grow(self.pieces, f"keys {self.references.get(name, name)}", held)

    def has_text_keys(self) -> bool:
        """Whether a list can have texts for keys. The keys of the others are numbers."""
        return self.foreign or not self.marks.isdisjoint(("keys", "loaded", "loaded own"))

    def holds_digits(self, part: Part) -> bool:
        """Whether an element of ``BASH_REMATCH`` stands for a group that takes only digits."""
        is_own = "text in a match" in self.marks or bool(self.pieces.get("loaded", NOTHING).keys)
        return not is_own and re.fullmatch("[1-9]", constant(part.key or ()) or "") is not None

    def indirect(self, name: str, held: Held) -> Held:
        if re.fullmatch(r"[1-9_A-Za-z]\w*", name):
            named = Argument(self.spell_variable(name), held)
            if all(is_known(text) for text in named.texts):
                return either(*(self.variable(text) for text in self.expose_name(named)))
            self.expose(held)
        return self.anything()

    def transformed(self, how: str, held: Held, texts: frozenset[str]) -> Held:
        if how == "P":
            self.prompt(held, texts)
        if how in "PE":
            return decoded(held)
        return edited(held if how in "ULu" else either(held, OPEN, Held(signs=ANY_SIGN) if how != "a" else NOTHING))
