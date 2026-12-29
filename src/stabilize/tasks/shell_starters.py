"""The programs in a shell command that start another program, such as ``env``, ``timeout`` and ``xargs``."""

from __future__ import annotations

import functools
import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_held import ALL_NAMES, NOTHING, OPEN, Held, edited, either, is_value, repeated, together
from stabilize.tasks.shell_names import ANY, Argument, can_be
from stabilize.tasks.shell_options import MANY, options
from stabilize.tasks.shell_outputs import writes_files
from stabilize.tasks.shell_parts import UnreadableError
from stabilize.tasks.shell_shells import SHELL, Shells, evaluates
from stabilize.tasks.shell_texts import OPENED, PROMPTS, side_by_side

if TYPE_CHECKING:
    from collections.abc import Sequence

SHELLS = ("sh", "bash", "dash", "ash", "rbash", "zsh", "ksh", "mksh", "busybox")
ASSIGNS = re.compile(r"(\w+)=")
_BEFORE_PLACE = re.compile(r"\A(?:--chdir=|-\w*?[CD](?=.))")
_ONE_WORD = re.compile(r"[\w./:@,+%=-]+")
_EXECUTES = ("-exec", "-execdir", "-ok", "-okdir", "-x", "-X")
_FOUND = ("{}", "{/}", "{//}", "{.}", "{/.}")


def places_of_code(words: Sequence[str | None]) -> list[tuple[int, int, bool]]:
    """For each shell in *words* its number, the number of its code or file, and whether this is code behind ``-c``."""
    found = []
    for start, name in enumerate(words):
        if not name or not SHELL.fullmatch(name.rpartition("/")[2]):
            continue
        at, letters = start + 1, ""
        while at < len(words) and re.match("[-+].", word := words[at] or "") and word != "--":
            letters += word[1:] if word[1] != "-" else ""
            at += 1 + (word in ("--rcfile", "--init-file") if word[1] == "-" else len(re.findall("[oO]", word)))
        at += at < len(words) and words[at] in ("-", "--")
        found.append((start, at, "c" in letters))
    return found


class Starters(Shells):
    def program(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        raise NotImplementedError

    def unknown(self, name: str, arguments: Sequence[Argument], words: list[str | None], given: Held) -> Held:
        raise NotImplementedError

    def write(self, held: Held, arguments: Sequence[Argument]) -> None:
        raise NotImplementedError

    def started(self, arguments: Sequence[Argument], given: Held) -> Held:
        raise NotImplementedError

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
        can_be_option = any(text.startswith("-") for text in (*own, *texts))
        return None if can_be_option or not (texts or len(own) == len(one.texts)) else ANY

    def set_for_program(self, one: Argument, *, always: bool) -> None:
        """A word such as ``NAME=text`` that gives a variable to a program."""
        for text in one.texts:
            name = ASSIGNS.match(text)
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
        if not found.known:
            raise UnreadableError("an option that is not known")
        if name in ("sudo", "doas") and not {"s", "i"}.isdisjoint(found.letters):
            raise UnreadableError("a shell of another user")
        if name == "env" and not {"S", "a"}.isdisjoint(found.letters):
            raise UnreadableError("words in one text, or another name for a program")
        others = [arguments[at] for at in found.others]
        changes = {"env": "C", "sudo": "D"}.get(name, "")
        entered = [arguments[at].texts for letter, at, _ in found.given if letter == changes]
        self.mark(*(f"enters {_BEFORE_PLACE.sub('', text)}" for texts in entered for text in texts))
        if name == "timeout":
            others = others[1:]
        while others and any(ASSIGNS.match(text) or (ANY in text and name == "env") for text in others[0].texts):
            if others[0].text is None and not any("=" in text or text == ANY for text in others[0].texts):
                break
            self.set_for_program(others[0], always=True)
            others = others[1:]
        if others and any(text.startswith("-") for text in others[0].texts):
            raise UnreadableError("an option behind another word")
        if not others or (name == "ionice" and not {"p", "P", "u"}.isdisjoint(found.letters)):
            return self.unknown(name, arguments, [one.text for one in arguments], given)
        if name == "time" and (found.letters or not found.certain):
            told = edited(together(*(one.held for one in arguments), self.pieces.get("exported", NOTHING)))
            self.mark("descriptors")
            self.store(told, (OPENED,))
            if not found.certain:
                self.write(told, arguments)
            elif writes_files(name, self.shown(arguments)):
                self.write(told, [arguments[at] for letter, at, _ in found.given if letter == "o"])
        at = next(number for number, one in enumerate(arguments) if one is others[0])
        rest = tuple(arguments[at + 1 :])
        if any(ANY in text for text in others[0].texts) and any(
            can_be(text.rpartition("/")[2], shell) for text in others[0].texts for shell in SHELLS
        ):
            return self.guess(rest, given)
        return either(*(self.program(text, rest, given) for text in sorted(others[0].texts)))

    def for_each(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        """``xargs`` and ``find``, which start a program with words that they read or find."""
        if name != "xargs":
            return self.find(name, arguments, given)
        found = options(name, self.shown(arguments))
        marks = [text or "{}" for letter, _, text in found.given if letter in "Ii"]
        if not found.known or any(ANY in mark for mark in marks) or found.texts("I").count(None):
            raise UnreadableError("an option that is not known")
        if not found.others:
            return either(edited(given), NOTHING)
        appends = not marks or not set("nLl").isdisjoint(found.letters)
        has_file = "a" in found.letters
        extra = edited(self.descriptor() if has_file else given)
        command = arguments[found.others[0] :]
        return self.start_with(command, marks, extra, given if has_file else NOTHING, appends=appends)

    def find(self, name: str, arguments: Sequence[Argument], given: Held) -> Held:
        """``find`` and ``fd``. Each command ends at a word ``;``, or at ``+`` behind ``{}``."""
        words = [one.text for one in arguments]
        found, outside, extra, at = [], [], either(self.stored(), OPEN), 0
        while at < len(words):
            outside.append(arguments[at])
            at += 1
            if words[at - 1] not in _EXECUTES and not self.can_execute(arguments[at - 1 :]):
                continue
            start = at
            while at < len(words) and words[at] != ";" and (words[at] != "+" or words[at - 1] != "{}"):
                at += 1
            if at > start:
                found.append(self.start_with(arguments[start:at], _FOUND, extra, given, appends=True))
                at = at if words[start - 1] is not None else start
        found.append(self.started(outside, given))
        return either(self.unknown(name, outside, [one.text for one in outside], NOTHING), *found)

    @staticmethod
    def can_execute(arguments: Sequence[Argument]) -> bool:
        """Whether the first of *arguments* is not known and can be ``-exec``, with a command behind it."""
        words = [one.text for one in arguments]
        if words[0] is not None or not ({";", "+"} & set(words)) or (words[1] or "-").startswith("-"):
            return False
        return any(can_be(text, one) for text in arguments[0].texts for one in _EXECUTES)

    def start_with(
        self, command: Sequence[Argument], marks: Sequence[str], extra: Held, given: Held, *, appends: bool
    ) -> Held:
        """A program starts *command* again and again, with texts that hold *extra* in the place of the *marks*."""
        rest = list(command)
        if any(SHELL.fullmatch((one.text or "").rpartition("/")[2]) for one in command):
            self.fill_shell(command, marks or ["{}"], extra)
            self.mark("shifts all")
        else:
            rest = [self.filled(one, marks, extra) for one in rest]
        if appends or "shifts all" in self.marks:
            rest.append(Argument(frozenset({ANY}), extra, True))
        return repeated(either(*(self.program(text, rest[1:], given) for text in sorted(rest[0].texts))))

    def fill_shell(self, arguments: Sequence[Argument], marks: Sequence[str], extra: Held) -> None:
        """A program puts a text that holds *extra* in the place of each of the *marks* in words that start a shell.

        Behind its code a shell takes the words as arguments. In front of the code they can be options or a file.
        """
        words = [one.text for one in arguments]
        filled = [at for at, word in enumerate(words) if word and any(mark in word for mark in marks)]
        if any(evaluates(words[at] or "") for at in filled):
            self.expose(extra)
        shells = places_of_code(words)
        for at in filled:
            start, place, is_code = max((one for one in shells if one[0] < at), default=(at, at, False))
            behind = [text for one in arguments[at + 1 :] for text in one.texts if not is_value(one.held)]
            is_option = not is_code and at == place and any(ANY in text or evaluates(text) for text in behind)
            if at < place or start == at or is_option:
                raise UnreadableError("a word in front of a shell or of its code")
            if at == place:
                run = self.run_filled if is_code else self.run_found
                self.in_shell("", (), NOTHING, functools.partial(run, extra))

    def run_found(self, extra: Held) -> Held:
        """A shell runs the file with a name that holds *extra*."""
        return self.run_file([Argument(frozenset({ANY}), extra)])

    def run_filled(self, extra: Held) -> Held:
        """A shell runs code with a text that holds *extra* in it."""
        return either(self.run_texts(extra), self.run_unknown(extra, apart=True) if extra.open else NOTHING)

    @staticmethod
    def filled(one: Argument, marks: Sequence[str], extra: Held) -> Argument:
        """The word *one* when a program puts a text that holds *extra* in the place of each of the *marks*."""
        if not any(mark in text for mark in marks for text in one.texts):
            return one
        texts = one.texts
        for mark in marks:
            texts = frozenset(text.replace(mark, ANY) for text in texts)
        return Argument(texts, side_by_side([one.held, extra])._replace(names=ALL_NAMES))
