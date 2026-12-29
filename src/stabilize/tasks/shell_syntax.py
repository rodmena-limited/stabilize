"""Reads a shell command into its commands, words and expansions.

``Reader`` takes the part of the shell language that bash, dash and zsh read in one way. It raises ``UnreadableError``
for everything else, for example a coprocess, an extended glob or a function substitution.
"""

from __future__ import annotations

import re

from stabilize.tasks.shell_expansions import BREAKS, NAME, Expansions
from stabilize.tasks.shell_parts import (
    LIST,
    TEXT,
    VALUE,
    VARIABLE,
    Assignment,
    Command,
    Part,
    Pipeline,
    Redirect,
    Script,
    UnreadableError,
    Word,
)

DECLARING = ("declare", "typeset", "local", "export", "readonly")
_CLOSING = frozenset(("then", "elif", "else", "fi", "do", "done", "esac", "}", ";;"))
RESERVED = _CLOSING | frozenset((
    "if", "for", "while", "until", "case", "in", "select", "function", "{", "[[", "]]", "!", "time", "coproc",
    "repeat", "foreach", "end", "nocorrect", "always",
))  # fmt: skip
_BLANK = re.compile(r"(?:[ \t]|\\\n)*")
_BARE = re.compile(r"[^\s;&|()<>'\"\\$`]+")
_ASSIGNED = re.compile(r"([^\W\d]\w*)(\+?=|\[)")
_LISTED = re.compile(r"([A-Za-z_]\w*)\+?=\(", re.ASCII)
_REDIRECT = re.compile(r"(\d+|\{[A-Za-z_]\w*\})?(<<<|<<-?|<>|<&|<|&>>|&>|>>|>&|>\||>)", re.ASCII)
_ELEMENT_DESCRIPTOR = re.compile(r"\{\w+\[")
_END_OF_DOCUMENT = re.compile(
    r"[ \t]*(?:'(?P<single>[^'\n]*)'|\"(?P<double>[^\"\n\\$`]*)\"|\\(?P<escaped>[^\s;&|<>()'\"\\`$]+)"
    r"|(?P<bare>[^\s;&|<>()'\"\\`$]+))(?=[\s;&|<>()]|\Z)"
)


class Reader(Expansions):
    """Reads the commands of *text*."""

    def whole(self) -> Script:
        script = self.script(frozenset())
        if not self.ended() or self.pending:
            raise UnreadableError("the command goes on")
        return script

    def blanks(self) -> None:
        start = self.pos
        if self.at("\\\n"):
            self.go_on()
        self.pos = _BLANK.match(self.text, self.pos).end()  # type: ignore[union-attr]
        if self.at("#"):
            if start == self.pos and self.text[self.pos - 1 : self.pos] == ")":
                raise UnreadableError("a comment without a blank")
            end = self.text.find("\n", self.pos)
            self.pos = len(self.text) if end < 0 else end

    def newline(self) -> None:
        self.pos += 1
        if self.waiting:
            raise UnreadableError("a here-document waits outside")
        for redirect, name, strips, expands in self.pending:
            end, behind = self.document_end(name, strips, expands)
            body = self.text[self.pos : end]
            if strips:
                body = re.sub(r"^\t+", "", body, flags=re.MULTILINE)
            redirect.word = self.inner(body).document() if expands else self.split(body, "heredoc")
            self.pos = behind
        self.pending = []

    def gap(self) -> None:
        """Blanks, comments and line ends."""
        self.blanks()
        while self.at("\n"):
            self.newline()
            self.blanks()

    def reserved(self) -> str:
        match = _BARE.match(self.text, self.pos)
        if match is None or match.group() not in RESERVED:
            return ""
        end = match.end()
        return match.group() if end == len(self.text) or self.text[end] in BREAKS else ""

    def script(self, ends: frozenset[str]) -> Script:
        """The pipelines up to a closing word in *ends*, which stays, or up to the end."""
        found: list[Pipeline] = []
        joint = ""
        self.depth += 1
        if self.depth > 60:
            raise UnreadableError("nested too deeply")
        while True:
            self.gap()
            word = ";;" if self.at(";;") or self.at(";&") else ")" if self.at(")") else self.reserved()
            if self.ended() or word in _CLOSING or word == ")":
                if word not in ends and (word or ends):
                    raise UnreadableError(f"unexpected {word or 'end'}")
                self.depth -= 1
                return tuple(found)
            commands, with_errors = self.pipeline()
            self.blanks()
            background = self.at("&") and not self.at("&&")
            found.append(Pipeline(commands, joint, background, with_errors))
            joint = next((mark for mark in ("&&", "||", "&", ";", "\n") if self.at(mark)), "")
            if joint in ("&&", "||"):
                self.pos += 2
            elif joint == "&" or (joint == ";" and not (self.at(";;") or self.at(";&"))):
                self.pos += 1
            elif joint == "" and not self.ended() and not self.at(")"):
                raise UnreadableError("no separator")
            if joint in ("&&", "||", "&", ";") and self.text.startswith("\\\n", self.pos):
                self.blanks()
                if self.text[self.pos : self.pos + 1] in tuple(";&|"):
                    raise UnreadableError("an operator over two lines")

    def pipeline(self) -> tuple[tuple[Command, ...], bool]:
        while self.reserved() in ("!", "time"):
            is_time = self.at("time")
            self.pos += 4 if is_time else 1
            self.blanks()
            if is_time and re.match(r"-p(?=\s)", self.text[self.pos :]):
                self.pos += 2
                self.blanks()
            if is_time and self.at("-"):
                raise UnreadableError("an option of time")
        commands = [self.command()]
        with_errors = False
        self.blanks()
        while self.at("|") and not self.at("||"):
            with_errors = with_errors or self.at("|&")
            self.pos += 2 if self.at("|&") else 1
            if self.at("\\\n"):
                self.blanks()
                if self.at("|") or self.at("&"):
                    raise UnreadableError("an operator over two lines")
            self.gap()
            if self.reserved() in ("!", "time"):
                raise UnreadableError("a prefix inside a pipeline")
            commands.append(self.command())
            self.blanks()
        return tuple(commands), with_errors

    def expect(self, word: str) -> None:
        self.gap()
        if self.reserved() != word:
            raise UnreadableError(f"no {word}")
        self.pos += len(word)

    def command(self) -> Command:
        start = self.pos
        if self.at("(("):
            self.only_in_bash()
            self.pos += 2
            command = Command("((", start, [self.arithmetic("))")])
        elif self.at("("):
            self.pos += 1
            command = Command("(", start, scripts=[self.script(frozenset({")"}))])
            self.pos += 1
        else:
            word = self.reserved()
            if not word:
                return self.simple()
            command = self.compound(word, start)
        self.blanks()
        while command.kind != "function" and self.redirect(command.redirects):
            self.blanks()
        return command

    def compound(self, word: str, start: int) -> Command:
        self.pos += len(word)
        command = Command(word, start)
        if word == "{":
            command.scripts = [self.script(frozenset("}"))]
            self.expect("}")
        elif word == "if":
            while True:
                command.scripts.append(self.script(frozenset({"then"})))
                self.expect("then")
                command.scripts.append(self.script(frozenset({"elif", "else", "fi"})))
                self.gap()
                closing = self.reserved()
                self.pos += len(closing)
                if closing == "else":
                    command.scripts.append(self.script(frozenset({"fi"})))
                    self.expect("fi")
                if closing != "elif":
                    break
        elif word in ("while", "until"):
            command.scripts = [self.script(frozenset({"do"})), self.block()]
        elif word == "for":
            self.loop(command)
        elif word == "case":
            self.case(command)
        elif word == "[[":
            self.test(command)
        elif word == "function":
            self.blanks()
            name = _BARE.match(self.text, self.pos)
            if name is None:
                raise UnreadableError("no name")
            self.pos = name.end()
            self.blanks()
            if self.at("("):
                self.parentheses()
            self.body(command, name.group())
        else:
            raise UnreadableError(word)
        return command

    def only_in_bash(self) -> None:
        if self.small:
            raise UnreadableError("a form that sh can read in another way")

    def block(self) -> Script:
        self.gap()
        closing = "}" if self.reserved() == "{" else "done"
        self.expect("{" if closing == "}" else "do")
        script = self.script(frozenset({closing}))
        self.expect(closing)
        return script

    def parentheses(self) -> None:
        self.pos += 1
        self.blanks()
        if not self.at(")"):
            raise UnreadableError("text in the parentheses of a function")
        self.pos += 1

    def body(self, command: Command, name: str) -> None:
        self.gap()
        if self.placeholder.search(name) or not (self.at("(") or self.reserved()):
            raise UnreadableError("a function without a body")
        command.kind, command.name = "function", name
        inner = self.command()
        command.scripts = [(Pipeline((inner,), "", False, False),)]

    def loop(self, command: Command) -> None:
        self.blanks()
        if self.at("(("):
            self.only_in_bash()
            self.pos += 2
            command.kind = "for (("
            command.words = [self.arithmetic("))")]
        else:
            name = NAME.match(self.text, self.pos)
            if name is None or self.text[name.end() : name.end() + 1] not in tuple(" \t\n;"):
                raise UnreadableError("no name")
            command.name, self.pos = name.group(), name.end()
            self.gap()
            if self.reserved() == "in":
                self.pos += 2
                self.blanks()
                while not self.ended() and self.text[self.pos] not in ";\n":
                    if self.text[self.pos] in "&|()":
                        raise UnreadableError("an operator in a list")
                    command.words.append(self.word())
                    self.blanks()
            else:
                command.words = [(Part(VARIABLE, "@", True),)]
        self.blanks()
        if self.at(";"):
            self.pos += 1
        command.scripts = [self.block()]

    def case(self, command: Command) -> None:
        self.blanks()
        command.words = [self.word()]
        self.expect("in")
        while True:
            self.gap()
            if self.reserved() == "esac":
                self.pos += 4
                return
            if self.at("("):
                self.pos += 1
            while True:
                self.blanks()
                command.words.append(self.word())
                self.blanks()
                mark = self.text[self.pos : self.pos + 1]
                self.pos += 1
                if mark == ")":
                    break
                if mark != "|":
                    raise UnreadableError("no pattern")
            command.scripts.append(self.script(frozenset({";;", "esac"})))
            if self.at(";"):
                self.pos += 3 if self.at(";;&") else 2

    def test(self, command: Command) -> None:
        """The words of ``[[ ]]``. An operator is a text without quotes."""
        while True:
            self.blanks()
            if self.at("\n"):
                self.only_in_bash()
                self.gap()
            if self.ended():
                raise UnreadableError("no ]]")
            if self.reserved() == "]]":
                self.pos += 2
                return
            mark = next((mark for mark in ("&&", "||", "(", ")", "<", ">") if self.at(mark)), "")
            if mark and not (self.at("<(") or self.at(">(")):
                self.only_in_bash()
                self.pos += len(mark)
                command.words.append((Part(TEXT, mark),))
                continue
            command.words.append(self.word(pattern=True))
            if command.words[-1] == (Part(TEXT, "=~"),):
                self.gap()
                command.words.append(self.word(pattern=True, expression=True))

    def redirect(self, found: list[Redirect]) -> bool:
        if self.placeholder.match(self.text, self.pos):
            return False
        match = _REDIRECT.match(self.text, self.pos)
        if match is None or (match[2] in "<>" and self.text[match.end() : match.end() + 1] == "(" and not match[1]):
            return False
        self.pos = match.end()
        operator = match[2]
        if self.sh and operator in ("&>", "&>>", "<<<"):
            raise UnreadableError("an operator of another shell")
        if self.at("\\\n"):
            self.go_on()
        redirect = Redirect(match[1] or "", operator, ())
        if operator in ("<<", "<<-"):
            name = _END_OF_DOCUMENT.match(self.text, self.pos)
            if name is None or self.placeholder.search(name.group()):
                raise UnreadableError("the end of a here-document")
            self.pos = name.end()
            text = next(name[group] for group in ("single", "double", "escaped", "bare") if name[group] is not None)
            self.pending.append((redirect, text, operator == "<<-", name["bare"] is not None))
        else:
            self.blanks()
            if self.ended() or (self.text[self.pos] in BREAKS and not (self.at("<(") or self.at(">("))):
                raise UnreadableError("no file")
            redirect.word = self.word()
        found.append(redirect)
        return True

    def simple(self) -> Command:
        command = Command("simple", self.pos)
        while True:
            self.blanks()
            if self.ended() or (self.text[self.pos] in "\n;&|)" and not self.at("&>")):
                break
            if self.redirect(command.redirects) or (not command.words and self.assignment(command)):
                continue
            if self.at("("):
                self.function(command)
                return command
            if _ELEMENT_DESCRIPTOR.match(self.text, self.pos):
                raise UnreadableError("an element for a descriptor")
            listed = _LISTED.match(self.text, self.pos)
            if listed is not None and command.words and self.declares(command.words):
                self.pos = listed.end()
                operator = "+=" if "+" in listed[0] else ""
                command.words.append((Part(LIST, listed[1], operator=operator, items=self.items()),))
                continue
            command.words.append(self.word(argument=bool(command.words)))
            if len(command.words) == 1:
                self.check_first(command.words[0])
        if not (command.words or command.assignments or command.redirects):
            raise UnreadableError("no command")
        return command

    @staticmethod
    def declares(words: list[Word]) -> bool:
        return any(len(word) == 1 and word[0].kind == TEXT and word[0].text in DECLARING for word in words[:3])

    def check_first(self, word: Word) -> None:
        """Refuse a word that becomes a reserved word or an assignment once its values stand in their places."""
        if any(part.kind not in (TEXT, VALUE) for part in word):
            return
        text = "".join(self.values.get(part.text, "") if part.kind == VALUE else part.text for part in word)
        joined = len(word) > 1 or word[0].kind == VALUE
        if text in RESERVED and not all(part.quoted and part.kind == TEXT for part in word):
            raise UnreadableError("a reserved word in parts")
        if joined and re.match(r"\w+(?:\+?=|\[)", text) and word[0].kind == VALUE:
            raise UnreadableError("a value that names a variable")

    def function(self, command: Command) -> None:
        if len(command.words) != 1 or command.assignments or command.redirects:
            raise UnreadableError("a parenthesis")
        name = command.words.pop()
        if any(part.kind != TEXT or part.quoted for part in name):
            raise UnreadableError("a function with a name in quotes")
        self.parentheses()
        self.body(command, "".join(part.text for part in name))

    def assignment(self, command: Command) -> bool:
        match = _ASSIGNED.match(self.text, self.pos)
        if match is None:
            return False
        if not match.group().isascii():
            raise UnreadableError("a name with a letter that only some languages take")
        start, index = self.pos, None
        self.pos = match.end()
        if match[2] == "[":
            index = self.arithmetic("]")
            if not (self.at("=") or self.at("+=")):
                raise UnreadableError("a subscript in a command")
            more = self.at("+")
            self.pos += 2 if more else 1
        else:
            more = match[2] == "+="
        if self.at("("):
            if index is not None:
                raise UnreadableError("a list in an element")
            self.pos += 1
            word: Word = (Part(LIST, match[1], items=self.items()),)
        elif self.at("\\\n"):
            raise UnreadableError("a value on the next line")
        else:
            word = self.word() if not self.ended() and self.text[self.pos] not in BREAKS else ()
            if not word and self.text.startswith(("<(", ">("), self.pos):
                word = self.word()
        if self.pos == start:
            raise UnreadableError("no value")
        command.assignments.append(Assignment(match[1], index, more, word))
        return True

    def items(self) -> tuple[Word, ...]:
        """The words of a list, up to its closing parenthesis. The ``key`` of a part of kind ``list`` is a subscript."""
        found: list[Word] = []
        while True:
            self.gap()
            if self.at(")"):
                self.pos += 1
                return tuple(found)
            if self.ended() or self.text[self.pos] in ";&|(":
                raise UnreadableError("no end of a list")
            if self.at("["):
                start = self.pos
                self.pos += 1
                index = self.arithmetic("]")
                if self.at("=") or self.at("+="):
                    self.pos += 1 if self.at("=") else 2
                    ends = self.ended() or self.text[self.pos] in BREAKS
                    found.append((Part(LIST, word=() if ends else self.word(), key=index),))
                    continue
                self.pos = start
            found.append(self.word())

    def document_end(self, name: str, strips: bool, expands: bool) -> tuple[int, int]:
        """Where the body of a here-document that starts here ends, and where the text behind its last line starts."""
        start = self.pos
        while start < len(self.text):
            line, end = self.line(start)
            while expands and end < len(self.text) and (len(line) - len(line.rstrip("\\"))) % 2:
                following, end = self.line(end)
                line = line[:-1] + following
            if (line.lstrip("\t") if strips else line) == name:
                if end != start + len(line) + 1 and end < len(self.text):
                    raise UnreadableError("the end of a here-document over two lines")
                return start, min(end, len(self.text))
            start = end
        return len(self.text), len(self.text)

    def line(self, start: int) -> tuple[str, int]:
        end = self.text.find("\n", start)
        end = len(self.text) if end < 0 else end
        return self.text[start:end], end + 1
