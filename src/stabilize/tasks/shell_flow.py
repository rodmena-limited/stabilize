"""Runs through the commands of a shell command and follows what they do with the texts in it.

``exposures`` returns what the evaluated texts of a command hold: arithmetic, subscripts, names of variables,
prompts, and words that can be a builtin which evaluates them.
"""

from __future__ import annotations

import re
import shutil
from typing import TYPE_CHECKING

from stabilize.tasks.shell_builtins import BUILTINS, FOREIGN, SPECIAL, UNKNOWN
from stabilize.tasks.shell_certain import UNSETTLING, is_harmless, sets
from stabilize.tasks.shell_code import Codes
from stabilize.tasks.shell_held import NOTHING, OPEN, Held, edited, either, is_value, together
from stabilize.tasks.shell_names import ANY, Argument, argument, can_be, is_known
from stabilize.tasks.shell_parts import (
    CODE,
    LIST,
    PROCESS,
    TEXT,
    Command,
    Part,
    Pipeline,
    Redirect,
    Script,
    UnreadableError,
    Word,
    constant,
    values_in,
)
from stabilize.tasks.shell_spelled import LATEST, PATH
from stabilize.tasks.shell_syntax import DECLARING
from stabilize.tasks.shell_texts import OPENED, OWN_FILES, side_by_side

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

_COMPARES = re.compile(r"-(?:eq|ne|lt|le|gt|ge)")
_HANDLER = "command_not_found_handle"
_LOOPS = ("while", "until", "for", "for ((")
_CAPTURES_DIGITS = re.compile(r"[^()]*(?:\((?:\[0-9\]|\[\[:digit:\]\])[+*]?\)[^()]*)+")
_MOST_ROUNDS = 40
_WITHOUT_HELP = ("echo", "test", "[", ":", "true", "false")


class Flow(Codes):
    """Reads the commands again and again until nothing changes, and collects the evaluated texts of the last time."""

    def exposures(self, script: Script) -> Sequence[Held]:
        self.main = script
        if "SHELLOPTS" in self.environment:
            self.mark("traced", "all exported")
        if "BASH_XTRACEFD" in self.environment:
            self.mark("traces")
        for self.round in range(1, _MOST_ROUNDS + 1):
            self.changed, self.exposed, self.time = False, [], 0
            self.settled, self.certain = self.environment.keys().isdisjoint(UNSETTLING), set()
            self.recent, self.defined = (OPEN,), set()
            self.run(script, OPEN)
            if not self.changed:
                return list(dict.fromkeys(self.exposed))
        raise UnreadableError("the texts do not settle")

    def run(self, script: Script, given: Held) -> tuple[Held, Held]:
        """What the commands of *script* print, and what they write as errors."""
        outputs, errors = [], []
        for pipeline in script:
            self.step()
            if not self.fixed:
                self.time += 1
            if pipeline.background:
                self.mark("unordered")
            before = self.recent
            output, error = self.pipeline(pipeline, given)
            if pipeline.joint in ("&&", "||") or len(pipeline.commands) > 1:
                self.recent = before if before == self.recent else None
            outputs.append(output)
            errors.append(error)
            if script is self.main:
                self.settle(pipeline)
        others = [self.opened(), self.pieces.get("trapped", NOTHING)]
        return side_by_side([side_by_side(outputs), *others]), side_by_side([side_by_side(errors), *others])

    def settle(self, pipeline: Pipeline) -> None:
        """Remember the variables that the command has surely set, as long as it is sure to go on."""
        command, functions = pipeline.commands[0], self.functions()
        if command.kind == "function" and pipeline.joint not in ("&&", "||"):
            self.defined.add(command.name)
        self.settled = self.settled and all(is_harmless(one, functions) for one in pipeline.commands)
        if self.settled:
            self.certain.update(sets(pipeline))

    def pipeline(self, pipeline: Pipeline, given: Held) -> tuple[Held, Held]:
        fixed, captured = self.fixed, self.captured
        if len(pipeline.commands) > 1:
            self.fixed = self.captured = True
        flow, errors = given, []
        for command in pipeline.commands:
            flow, error = self.command(command, flow)
            if pipeline.with_errors:
                flow = together(flow, error)
            errors.append(error)
        self.fixed, self.captured = fixed, captured
        return flow, together(*errors)

    def command(self, command: Command, given: Held) -> tuple[Held, Held]:
        outer, said, self.said = self.input, self.said, NOTHING
        self.input = either(given, self.descriptor() if "input" in self.marks else NOTHING)
        given = self.redirected_input(command.redirects, self.input)
        if any(one.operator.startswith("<") for one in command.redirects) and self.is_exec(command):
            self.store(given, (OPENED,))
            self.mark("input")
        self.input = either(self.input, given)
        if command.kind == "simple":
            output, error = self.simple(command, given)
        elif command.kind == "function":
            self.define(command)
            output, error = NOTHING, NOTHING
        else:
            self.input = given
            output, error = self.compound(command, given)
        if "traced" in self.marks or command.kind == "(":
            error = either(error, self.anything())
            if not self.marks.isdisjoint(("traces", "named any", "loaded own")):
                self.mark("descriptors")
                self.store(self.anything(), (OPENED,))
        files = [self.said, *(self.held(one.word) for one in command.redirects if not one.operator.startswith("<<"))]
        files += [self.pieces.get(one, NOTHING) for one in ("own name", "message")]
        files.append(self.variables.get("TIMEFORMAT", NOTHING))
        refused = either(edited(together(*files)), OPEN)
        output, error = self.redirected_output(command, output, either(error, refused))
        self.input, self.said = outer, said
        return output, either(error, refused)

    def compound(self, command: Command, given: Held) -> tuple[Held, Held]:
        kind, fixed, recent = command.kind, self.fixed, self.recent
        if kind == "((":
            self.said = self.held(command.words[0])
            self.expose(self.said)
            return NOTHING, NOTHING
        if kind == "[[":
            self.test(command.words)
            return NOTHING, NOTHING
        if kind in _LOOPS:
            self.fixed, self.recent = True, None
        if kind == "for ((":
            self.said = self.held(command.words[0])
            self.expose(self.said)
        elif kind == "for":
            for found in self.arguments(command.words):
                for one in found:
                    self.assign(command.name, one.held, one.texts)
                    self.said = either(self.said, one.held)
        elif kind == "case":
            self.said = either(*(self.held(word) for word in command.words))
        outputs, errors = [], []
        for number, script in enumerate(command.scripts):
            self.recent = None if number > 1 or (number and kind != "if") else self.recent
            output, error = self.run(script, given)
            outputs.append(edited(output) if kind in _LOOPS else output)
            errors.append(error)
        self.fixed = fixed
        self.recent = recent if kind == "(" else self.recent if kind == "{" else None
        return side_by_side(outputs), side_by_side(errors)

    def test(self, words: Sequence[Word]) -> None:
        """The words between ``[[`` and ``]]``."""
        texts = [next(iter(found)) if len(found := self.spell(word)) == 1 else ANY for word in words]
        for number, (word, text) in enumerate(zip(words, texts, strict=True)):
            held = self.held(word)
            self.said = either(self.said, held)
            before = texts[number - 1] if number else ""
            behind = texts[number + 1] if number + 1 < len(texts) else ""
            if _COMPARES.fullmatch(before) or _COMPARES.fullmatch(behind):
                self.expose(held)
            elif before in ("-v", "-R"):
                self.expose_name(Argument(frozenset({text}), held))
            elif before == "=~" and number > 1:
                self.grow(self.variables, "BASH_REMATCH", edited(self.held(words[number - 2])))
                if _CAPTURES_DIGITS.fullmatch(text) is None:
                    self.mark("text in a match")

    def define(self, command: Command) -> None:
        """A function: its body runs with everything that a call can give to it."""
        name = command.name
        self.mark(f"function {name}")
        if "all exported" in self.marks:
            self.grow(self.pieces, "exported", self.anything())
        self.grow(self.pieces, "kept", Held(values_in(command.scripts), edited=True))
        state = self.anytime, self.function, self.fixed, self.recent
        self.anytime, self.function, self.fixed, self.recent = True, name, True, None
        output, error = self.run(command.scripts[0], self.pieces.get(f"input {name}", OPEN))
        self.grow(self.pieces, f"output {name}", output)
        self.grow(self.pieces, f"errors {name}", error)
        self.said = either(output, error)
        self.anytime, self.function, self.fixed, self.recent = state

    def redirected_input(self, redirects: Sequence[Redirect], given: Held) -> Held:
        for redirect in redirects:
            operator, text = redirect.operator, constant(redirect.word)
            if operator in ("<<<", "<<", "<<-"):
                held = self.held(redirect.word)
                self.said = either(self.said, held)
                self.remember(redirect.word)
            elif operator in ("<", "<>"):
                is_process = any(part.kind == PROCESS for part in redirect.word)
                held = self.held(redirect.word) if is_process else self.file(self.spell(redirect.word))
                self.held(redirect.word)
            elif operator == "<&" and text != "-":
                held = given if text == "0" else self.descriptor()
            else:
                continue
            if redirect.descriptor in ("", "0"):
                given = held
            else:
                self.store(held, (OPENED,))
        return given

    def redirected_output(self, command: Command, output: Held, error: Held) -> tuple[Held, Held]:
        """What is left of *output* and *error* behind the redirections of *command*."""
        places = {"1": "output", "2": "error"}
        extra = NOTHING
        files: set[str] = set()
        for redirect in command.redirects:
            operator = redirect.operator
            if operator.startswith("<") and operator != "<>":
                continue
            texts = self.spell(redirect.word)
            text = next(iter(texts)) if len(texts) == 1 else ANY
            if operator == ">&" and (text == "-" or (text.isdigit() and text.isascii())):
                places[redirect.descriptor or "1"] = places.get(text, "opened") if text != "-" else "nothing"
                continue
            held = self.held(redirect.word)
            if any(part.kind == PROCESS for part in redirect.word):
                extra = either(extra, held)
                self.grow(self.pieces, "fed", either(output, error))
            place = {"/dev/null": "nothing", "/dev/stderr": places["2"], "/dev/stdout": places["1"]}.get(text, "file")
            if place == "file":
                self.mark(*(f"file {one}" for one in texts))
                self.name_file(held)
                files |= texts
                place = "opened" if operator == ">&" or OWN_FILES.search(text) else place
            for descriptor in ("1", "2") if operator in ("&>", "&>>", ">&") else (redirect.descriptor or "1",):
                places[descriptor] = place
        if places.keys() != {"1", "2"} or "opened" in places.values():
            self.mark("descriptors")
        if self.is_exec(command):
            self.redirect_all(places)
            self.mark(*(f"prints to {one}" for one in files))
        found: dict[str, list[Held]] = {"output": [extra], "error": [], "file": [], "opened": [], "nothing": []}
        for descriptor, held in (("1", output), ("2", error)):
            found[places[descriptor]].append(held)
        self.store(together(*found["file"]), files or (ANY,))
        self.store(together(*found["opened"]), (OPENED, *files))
        if "all stored" in self.marks:
            printed = either(output, error)
            self.store(printed, [one.partition(" to ")[2] for one in self.marks if one.startswith("prints to ")])
            self.store(printed if printed.keys else NOTHING, (ANY, OPENED))
        output, error = together(*found["output"]), together(*found["error"])
        return (together(output, error),) * 2 if "one output" in self.marks else (output, error)

    def is_exec(self, command: Command) -> bool:
        """Whether a command can be ``exec`` without a program, which redirects everything behind it."""
        if command.kind != "simple" or not command.redirects:
            return False
        words = [self.spell(word) for word in command.words]
        while len(words) > 1 and not words[0].isdisjoint(("command", "builtin", "")):
            words = words[1:]
        return len(words) == 1 and any(can_be(text, "exec") for text in words[0])

    def redirect_all(self, places: Mapping[str, str]) -> None:
        if not {"file", "opened"}.isdisjoint((places["1"], places["2"])):
            self.mark("all stored", "unordered")
        if (places["2"] == "output" or places["1"] == "error") and (self.captured or self.anytime):
            self.mark("one output")

    def simple(self, command: Command, given: Held) -> tuple[Held, Held]:
        alone = not command.words
        for one in command.assignments:
            self.set(one.name, one.key, one.word, more=one.more, exported=not alone)
        if alone:
            self.recent = ()
            reads = not command.assignments and any(one.operator.startswith("<") for one in command.redirects)
            return given if reads else NOTHING, NOTHING
        name = self.spell(command.words[0])
        if any(text in DECLARING for text in name):
            words = [Part(TEXT, text, True) for text in name if text in DECLARING]
            for word in words:
                self.declare(command.words[1:], exported=word.text == "export")
            if len(words) == len(name):
                self.recent = None
                self.keep_last(self.said, *(self.held(word) for word in command.words[1:] if word[0].kind != LIST))
                return self.printed_variables([self.declared(word) for word in command.words[1:]]), NOTHING
        elif any(part.kind == LIST for word in command.words for part in word):
            raise UnreadableError("a list for a command")
        if [part.kind for part in command.words[0]] == [CODE] and is_value(self.held(command.words[0])):
            self.mark("loaded")
            return self.unknown(
                "", [Argument(frozenset({ANY}), self.held(word)) for word in command.words], [], given
            ), given
        outputs, errors, latest = [], [], []
        for arguments in self.arguments(command.words):
            self.step()
            output, error = self.call(arguments, given)
            outputs.append(output)
            errors.append(error)
            latest += [one.held for one in arguments]
            self.keep_last(*(one.held for one in arguments))
        self.recent = tuple(dict.fromkeys(latest))
        return either(*outputs), either(*errors)

    def keep_last(self, *words: Held) -> None:
        """Remember what the words of a command hold, because ``$_`` can be one of them later."""
        for held in words:
            if held not in self.last:
                self.last[held] = None
                self.changed = True

    def declared(self, word: Word) -> Argument:
        """A word of a declaration. A list stands behind the name of its variable."""
        return Argument(frozenset({word[0].text}) if word[0].kind == LIST else self.spell(word))

    def set(self, name: str, index: Word | None, word: Word, *, more: bool = False, exported: bool = False) -> None:
        """The assignment ``name=word`` or ``name[index]=word``."""
        name = self.references.get(name, name)
        if name in ("BASH_ALIASES", "BASH_CMDS", "SHELLOPTS", "BASHOPTS"):
            raise UnreadableError(f"a text for {name}")
        if index is not None:
            self.expose(self.held(index))
            self.add_key(name, self.held(index))
            self.mark(f"list {name}")
        if word and word[0].kind == LIST:
            self.mark(f"list {name}")
            if more and not self.fixed:
                self.time += 1
            found = self.arguments([item for item in word[0].items if not self.keyed_item(name, item)])
            for arguments in found:
                self.said = either(self.said, *(one.held for one in arguments))
                self.assign(name, either(*(one.held for one in arguments)), frozenset({ANY}), listed=True)
                self.add_key(name, either(*(one.held for one in arguments)) if "keys" in self.marks else NOTHING)
                self.remember_list(name, arguments, more=more)
            return
        held = self.held(word)
        self.said = either(self.said, held)
        self.remember(word)
        if exported:
            self.mark(f"exported {name}")
            self.grow(self.pieces, "exported", held)
        self.assign(name, held, self.spell(word) if index is None else frozenset({ANY}), more=more)

    def keyed_item(self, name: str, item: Word) -> bool:
        """Take an item such as ``[key]=word`` of a list."""
        part = item[0]
        if part.kind != LIST:
            return False
        key, held = self.held(part.key or ()), self.held(part.word)
        self.said = either(self.said, key, held)
        self.expose(key)
        self.add_key(name, key)
        self.lists.setdefault(name, {})
        self.assign(name, held, frozenset({ANY}))
        return True

    def remember_list(self, name: str, arguments: tuple[Argument, ...], *, more: bool) -> None:
        """Keep the words of a list. In a loop or in a function it can grow any number of times."""
        shown = tuple(item._replace(word=()) for item in arguments)
        found = [shown]
        if more and (self.anytime or self.fixed):
            shown = (Argument(frozenset({ANY}), either(*(one.held for one in arguments)), True),)
        if more:
            time = LATEST if self.anytime else self.time
            before = [one for at, known in self.lists.get(name, {}).items() if at < time for one in known]
            found = [(*one, *shown) for one in before or [()]]
        for one in found:
            self.keep_list(name, one)

    def call(self, arguments: tuple[Argument, ...], given: Held) -> tuple[Held, Held]:
        """The command *arguments*, whose first word can be one of several names."""
        if not arguments:
            return NOTHING, NOTHING
        first, rest = arguments[0], arguments[1:]
        outputs, errors = [], []
        for text in sorted(first.texts):
            words = [text]
            if first.splits and text.startswith(ANY):
                outputs.append(self.call(rest, given)[0])
            if first.splits and not text:
                found = self.call(rest, given)
            elif not is_known(words[0]) and self.can_be_special(words[0]):
                found = self.guess(arguments, given), NOTHING
                for name in self.functions():
                    if can_be(words[0], name):
                        self.named(name, rest, given)
            else:
                extra = tuple(argument(word) for word in words[1:])
                if ANY in words[0] and first.splits:
                    extra = (first._replace(texts=frozenset({ANY})),)
                found = self.named(words[0], (*extra, *rest), given)
            outputs.append(found[0])
            errors.append(found[1])
        held = [one.held for one in arguments]
        return either(*outputs), either(*errors, edited(together(*held, given)))

    def can_be_special(self, text: str) -> bool:
        """Whether a name that is not known in full can be the name of a builtin that evaluates its words."""
        if "/" in text:
            return False
        return any(can_be(text, name) for name in (*SPECIAL, *self.functions()))

    def functions(self) -> list[str]:
        return sorted(mark.partition(" ")[2] for mark in self.marks if mark.startswith("function "))

    def guess(self, arguments: tuple[Argument, ...], given: Held) -> Held:
        """A command whose name is not known. It can print the command itself, or run a file or its input."""
        held = together(*(one.held for one in arguments), given if given.keys else NOTHING)
        self.expose(held)
        self.store(held)
        self.unknown("", arguments, [one.text for one in arguments], given)
        if given != OPEN:
            self.run_texts(given)
        for at, one in enumerate(arguments):
            if self.can_be_written(one.texts, runs=True):
                self.run_file(arguments[at:])
        return self.anything()

    def named(self, name: str, arguments: tuple[Argument, ...], given: Held) -> tuple[Held, Held]:
        """The command *name*: a function, a builtin or a program."""
        found: list[tuple[Held, Held]] = []
        if f"function {name}" in self.marks:
            self.pass_arguments(name, arguments)
            self.grow(self.pieces, f"input {name}", given)
            found.append((self.pieces.get(f"output {name}", NOTHING), self.pieces.get(f"errors {name}", NOTHING)))
            if name not in BUILTINS and not self.can_be_program(name):
                return found[0]
        if f"BASH_FUNC_{name}%%" in self.environment:
            raise UnreadableError("a function from the environment")
        if name in UNKNOWN or (self.foreign and name in FOREIGN):
            raise UnreadableError(f"the builtin {name}")
        builtin: Callable[..., Held] | None = BUILTINS.get(name)
        if not builtin and f"function {_HANDLER}" in self.marks:
            found.append(self.named(_HANDLER, (argument(name), *arguments), given))
        output = builtin(self, arguments, given) if builtin else self.program(name, arguments, given)
        if (
            builtin
            and name not in _WITHOUT_HELP
            and any(can_be(text, "--help") for one in arguments for text in one.texts)
        ):
            output = either(output, OPEN)
        if self.foreign and builtin and name not in ("echo", ":", "true", "false", "cd", "pwd"):
            self.expose_in_foreign(name, arguments)
        told = output if builtin else either(output, self.pieces.get("exported", NOTHING))
        found.append((output, edited(told) if told.keys else NOTHING))
        return either(*(one for one, _ in found)), either(*(one for _, one in found))

    def can_be_program(self, name: str) -> bool:
        """Whether the name of a function can start a program: before the function is there, or behind ``command``."""
        is_function = name in self.defined and not self.anytime and f"unset {name}" not in self.marks
        if is_function and not self.past_functions:
            return False
        if name not in self.found:
            self.found[name] = shutil.which(name, path=self.environment.get("PATH", PATH)) is not None
        return self.found[name] or self.is_own(name)

    def expose_in_foreign(self, name: str, arguments: tuple[Argument, ...]) -> None:
        """Another shell can evaluate the words of its builtins, except the texts that ``printf`` only prints."""
        if name == "printf" and arguments and re.fullmatch(r"(?:[^%]|%s)*", arguments[0].text or "%d"):
            return
        self.expose(together(*(one.held for one in arguments)))
