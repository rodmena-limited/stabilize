"""Follows the values of a shell command into the words that the shell evaluates.

``Reach`` starts at the words that a command evaluates and goes back through the variables they mention, to the
texts that the command gives to those variables. ``holds_value`` says whether a value can be among them.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, NamedTuple

from stabilize.tasks.shell_channels import Channels
from stabilize.tasks.shell_variables import (
    COMPUTED,
    DERIVED,
    DOCUMENT,
    DYNAMIC,
    END,
    LITERAL,
    MASKED,
    NAME,
    NAMING,
    ORDINARY,
    OUTPUT,
    PARENTHESIS,
    SCOPE,
    TEST,
    TOKEN,
    VALUE,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Sequence

    from stabilize.tasks.shell_variables import Variables

_NAME = r"[A-Za-z_]\w*"
_WORD = re.compile(_NAME)
_IN_BRACKETS = re.compile(rf"\[[^\]]*|{TEST}[^\]\s]*")
_LAST_WORDS = re.compile(
    r"_|REPLY|OPTARG|MAPFILE|COPROC|OLDPWD|PWD|DIRSTACK|BASH(?!PID\Z|_SUBSHELL\Z|_ENV\Z|_VERS\w*\Z)\w*"
)
_POSITIONAL = "0123456789@*"
_KEPT, _GIVEN = "\x05", "\x06"
_NO_FILE = (MASKED, _GIVEN)
_HOMES = {"~": "HOME", "~+": "PWD", "~-": "OLDPWD"}
_UNKNOWN = f"[{DYNAMIC}{COMPUTED}]"
_LONE = re.compile(f"{COMPUTED}(?!{DERIVED})")
_FIXED = rf"(?:[^;&|<>()\n*?\[\\{TEST}{NAME}{VALUE}{OUTPUT}{SCOPE}{COMPUTED}{DYNAMIC}])*"
_TRIMMED = rf"(?:\|\s*(?:cut|tr\s+-\w*d\w*)\s{_FIXED})*\s*\Z"
_COUNTED = re.compile(
    rf"(?:[^;&\n]*[^|;&\n]\|)?\s*(?:wc(?:\s+-\w+)*|tr\s+-(?:cd|dc)\s+{END}*(?:0-9|{TEST}:digit:\]){END}*)"
    rf"(?:\s*<(?:<<)?\s*[^\s;&|<>()]+)?\s*{_TRIMMED}"
    rf"|\s*(?:wc\s|[ef]?grep\s+-\w*c){_FIXED}{_TRIMMED}"
)
_OPENS = re.compile(rf"[\[{TEST}]|\\(?:[0-7xuU]|\W|\Z)")
_DOLLAR = re.compile(rf"[{DYNAMIC}{COMPUTED}\\]|{NAME}(?![\w@*?$!#-])")
_WRITTEN_DOLLAR = re.compile(rf"{NAME}(?![\w@*?$!#-])|{DYNAMIC}|{COMPUTED}(?!{DERIVED})|\\[0-7xuU\\]")
_INSERTED = re.compile(rf"[$`(\\]|{NAME}(?![\w@*?$!#-])")
_NEW_TEXT = re.compile(r"\A[^/:]*//?[^/]*/(?P<new>[\s\S]*)|\A[^/]*?:?[-=+](?P<other>[\s\S]*)")
_EDITS = re.compile(r"(?<![\w-])(?:tr|g?awk|perl|sed)(?![\w-])")
_PUTS_IN = re.compile(
    r"(?<![\w-])tr\s[^;&|\n]*(?:[$`(]|\\[0-7])"
    r"|(?<![A-Za-z])[sy](?P<mark>[/|,#@!])(?:(?!(?P=mark)).)*(?P=mark)(?:(?!(?P=mark)).)*(?:[$`(]|\\[xdoc0])(?:(?!(?P=mark)).)*(?P=mark)"
    r"|\"[^\"\n]*[$`][^\"\w({]*\""
)
_AS_WRITTEN = str.maketrans({DYNAMIC: "$", PARENTHESIS: "(", MASKED: " ", TEST: "["})
_PRINTF = re.compile(r"(?:^|[\s;&|({}!])printf\s+(?:--\s+)?-v\s*(?P<target>[^\s;&|]+)")
_NAMES = re.compile(rf"(?:^|[\s;&|({{}}!])(?:{NAMING})\s(?P<words>[^;&|\n]*)")
_READS = re.compile(r"(?:^|[\s;&|({}!])(?:read|mapfile|readarray|getopts|vared)\s(?P<words>[^;&|\n<]*)")
_RUNS = re.compile(r"(?:^|[\s;&|({}!])(?:eval|trap)\s")
_ARGUMENT = re.compile(r"[!#]?([0-9]+|[@*#])")
_HERE_STRING = re.compile(r"<<<")
_ENDS_WITH_INPUT = re.compile(r"[^<>]*<[<&\s]*[^\s<>]+\s*")
_PIPE = re.compile(rf"(?<!\|)\|(?!\|)|>\s*\((?={SCOPE})")
_INPUT = re.compile(r"<[<&-]*[ \t]*(?P<word>\(?[^\s;&|<>]+)")
_ENDS_BLOCK = re.compile(rf"(?:\}}|\b(?:done|fi|esac))[\s{END}]*\Z")
_ALONE = re.compile(rf"{END}*(?:{VALUE}[0-9]+|{NAME}(?P<argument>[1-9@])){END}*")
_REFERS = re.compile(
    r"(?:^|[\s;&|({}!])(?:(?:declare|typeset|local|export|readonly)(?=\s)(?:\s+-\w+)*?\s+-\w*n\w*(?:\s+-\w+)*|nameref)"
    r"\s+(?P<words>[^;&|\n]*)"
)
_UNITS = re.compile(r"\|\||[;&\n]+")
_HERE = re.compile(r"<<<[ \t]*\S+|[0-9]*>{1,2}(?:&[ \t]*[0-9-]+|[ \t]*\S+)")
_PREFIXES = re.compile(r"\A(?:\s|(?:\{|!|then|do|else|if|elif|while|until)(?=\s)|\w+=\S*(?=\s))+")
_OPERANDS = dict.fromkeys(("echo", "printf", ":", "true"), 1_000)
_OPERANDS |= dict.fromkeys(("cat", "head", "tail", "cut", "sort", "uniq"), 0)
_OPERANDS |= {"tr": 2} | dict.fromkeys(("grep", "egrep", "fgrep", "sed", "jq", "awk"), 1)
_MAKES_TEXT = re.compile(
    r"(?<![\w.-])(?:python[\d.]*|perl|ruby|node|deno|bun|php|lua\w*|tclsh|java|go|Rscript|julia|octave|guile|emacs|vim?|ex|ed|m4|\w*sh|busybox|dc|xxd|od|hexdump"
    r"|base(?:32|64|nc)|openssl|uudecode|iconv|gunzip|zcat|bzcat|xzcat|gpg|env|printenv|eval|source)(?![\w-])"
    r"|%c|getline|\\[doc]|implode|ascii|@base|\bu?n?i?chr\b|\bchar\b|\bunhex\b|--color|\binput|\$__|\bsystem\b|(?:^|\s)-\w*f(?=\s)"
)
_RANGE = re.compile(r"(?!(?:[a-z]-[a-z]|[A-Z]-[A-Z]|[0-9]-[0-9])).-.")
_LITERALS = re.compile(rf"{LITERAL}([0-9]+){END}")
_COPROCESS = re.compile(r"(?<![\w-])coproc(?![\w-])")


def _as_operand(token: re.Match[str]) -> str:
    """A mark for *token* that shows whether it is a value, another word, or no word at all."""
    if token["kind"] in (VALUE, DOCUMENT):
        return _GIVEN if token["kind"] == VALUE else f" {_GIVEN} "
    return "" if token.group() == END else _KEPT


def _target(word: str) -> str:
    """The name of the variable that *word* sets, as an argument of ``read`` or ``declare``."""
    return re.split(rf"\+?=|[\[{TEST}]", word, maxsplit=1)[0]


class Evaluated(NamedTuple):
    """Words that a shell evaluates. With *names* each name in them stands for the variable's text.

    With *apart* the shell evaluates each word for itself, as ``let`` does. A value that is such a word is left
    out: it has no ``[`` of its own, and the other words cannot put one in front of it.
    """

    text: str
    names: bool
    apart: bool = False


class Dangers(NamedTuple):
    """What each value can do in evaluated words, and whether one of them has a ``[`` of its own.

    One of the *commands* holds a command, or does so once other characters of it are gone. One of the *rests* makes
    a command behind a ``$``. One of the *parts* makes one when a program or a parameter puts a ``$`` into it.
    """

    commands: Sequence[bool]
    rests: Sequence[bool]
    parts: Sequence[bool]
    opens: bool


class _Behind(NamedTuple):
    """What is behind evaluated words: a value, a ``[``, and a ``$`` that the shell has not expanded yet.

    A text that is not known counts as both characters. *inserts* says that a program or a parameter can put a ``$``
    between the characters of a value.
    """

    value: bool
    bracket: bool
    dollar: bool
    inserts: bool


class Reach:
    """The way back from evaluated words to the values.

    *risky* says for each value whether it can hold a command. *derived* holds the insides of parameters such as
    ``${x%.*}``, and *documents* the here-documents. *joins* says whether two values that stand side by side can
    make a ``[``, and whether they can make a ``$``.
    """

    def __init__(
        self,
        variables: Variables,
        risky: Sequence[bool],
        derived: Sequence[str],
        documents: Sequence[str],
        joins: tuple[bool, bool],
    ) -> None:
        self._variables = variables
        self._risky = risky
        self._derived = derived
        self._documents = documents
        self._joins = joins
        self._given: dict[str, list[str]] = {}
        self._read: set[str] = set()
        self._reads_unknown = False
        self._loose: list[str] = []
        self._other_names: dict[str, set[str]] = {}
        self._references: set[str] = set()
        self._fed: bool | None = None
        self._is_feeding = False
        self._is_settled = False
        self._inserting: bool | None = None
        self._brackets: bool | None = None
        self._channels: Channels | None = None
        for raw, spelled in variables.segments.items():
            self._note_targets(raw, [raw, *spelled])

    def _note_targets(self, raw: str, spelled: Iterable[str]) -> None:
        """Note the variables that the command *raw* sets, except by a plain assignment."""
        plain = {_target(word) for match in _NAMES.finditer(raw) for word in match["words"].split() if "=" in word}
        cut = _ENDS_WITH_INPUT.fullmatch(raw) is not None
        for text in dict.fromkeys((one.partition("<")[0] if cut else one).replace(END, "") for one in spelled):
            if _RUNS.search(text):
                self._loose.append(raw)
            for match in _REFERS.finditer(text):
                self._note_references(match["words"].split())
            read = [_target(word) for match in _READS.finditer(text) for word in match["words"].split()]
            named = [_target(word) for match in _NAMES.finditer(text) for word in match["words"].split()]
            named += [_target(match["target"]) for match in _PRINTF.finditer(text)]
            if "<" in _HERE_STRING.sub("", raw) or (_HERE_STRING.search(raw) is None and DOCUMENT not in raw):
                self._read.update(name for name in read if _WORD.fullmatch(name))
                self._reads_unknown = self._reads_unknown or any(re.search(_UNKNOWN, name) for name in read)
            for name in {*read, *named} - plain:
                if _WORD.fullmatch(name):
                    self._given.setdefault(name, []).append(raw)
                elif re.search(_UNKNOWN, name):
                    self._loose.append(raw)

    def _note_references(self, words: Iterable[str]) -> None:
        """Note the names in *words*, the arguments of ``declare -n``, that stand for another variable."""
        for word in words:
            name, _, other = word.partition("=")
            if _WORD.fullmatch(other) and _WORD.fullmatch(name) and ORDINARY not in other:
                self._other_names.setdefault(name, set()).add(other)
                self._other_names.setdefault(other, set()).add(name)
            elif _WORD.fullmatch(name):
                self._references.add(name)

    def holds_value(self, evaluated: Iterable[Evaluated], *, bracket: bool = False) -> bool:
        """Whether a value with a command can get into *evaluated*.

        A value that goes through the output of another program counts only when something can put a ``[`` in
        front of it, or when *bracket* says that it needs none.
        """
        words = self._words(evaluated)
        if self._walk(words, outputs=False).value:
            return True
        behind = [self._walk([word], outputs=True) for word in words]
        return any(one.value and (one.bracket or bracket) for one in behind)

    def completes_command(self, evaluated: Iterable[Evaluated], *, bracket: bool, inserted: bool = False) -> bool:
        """Whether a value can get behind both a ``[`` and a ``$`` in *evaluated*.

        *bracket* says that the command shows a ``[``, wherever that is. With *inserted* only a ``$`` counts that
        gets into the value.
        """
        behind = [self._walk([word], outputs=True) for word in self._words(evaluated)]
        return any(
            one.value and (one.inserts if inserted else one.dollar) and (one.bracket or bracket) for one in behind
        )

    def _words(self, evaluated: Iterable[Evaluated]) -> Sequence[Evaluated]:
        return list(dict.fromkeys(one for word in evaluated for one in (self._apart(word) if word.apart else [word])))

    def _apart(self, evaluated: Evaluated) -> Iterator[Evaluated]:
        """The words of *evaluated* one by one, with the words of ``$@`` in its place."""
        pending, seen = [evaluated.text], {evaluated.text}
        while pending:
            for word in pending.pop().split():
                match = _ALONE.fullmatch(word)
                if match is None:
                    yield Evaluated(word, evaluated.names)
                elif match["argument"]:
                    held = self._variables.holds.get(match["argument"], [])
                    if self._loose or self._is_open_to_any(match["argument"]):
                        yield Evaluated(word, evaluated.names)
                    pending += [text for text in held if text not in seen]
                    seen.update(held)

    def _walk(self, words: Iterable[Evaluated], *, outputs: bool) -> _Behind:
        pending = list(words)
        seen: set[Evaluated | str] = set()
        found = opened = dollar = inserts = inserting = False
        sources: set[int] = set()
        while pending:
            word = pending.pop()
            if word in seen:
                continue
            seen.add(word)
            text = word.text
            opened = opened or _OPENS.search(text.replace(END, "")) is not None
            dollar = dollar or _DOLLAR.search(text) is not None
            found = found or (_LONE.search(text) is not None and any(self._risky))
            names = self._names_in(word)
            for match in TOKEN.finditer(text):
                kind, index = match["kind"], int(match["index"] or 0)
                if kind == VALUE:
                    found = found or self._risky[index]
                    sources.add(index)
                elif kind == LITERAL:
                    found = found or (DYNAMIC in self._variables.literals[index] and any(self._risky))
                    pending.append(Evaluated(self._variables.literals[index], word.names))
                elif kind == SCOPE:
                    pending.append(Evaluated(self._variables.closed[index], word.names))
                elif kind == DERIVED:
                    pending.append(Evaluated(self._derived[index], True))
                    puts, may_put = self._replaces(self._derived[index])
                    inserts, inserting = inserts or puts, inserting or may_put
                    argument = _ARGUMENT.match(self._derived[index])
                    names += ["@" if len(argument[1]) > 1 or argument[1] == "#" else argument[1]] if argument else []
                elif kind == DOCUMENT:
                    pending.append(Evaluated(self._documents[index], False))
                elif kind == OUTPUT and _COUNTED.match(self._variables.closed[index]) is None:
                    inner = self._variables.closed[index]
                    other = not self._passes_on(inner)
                    opened, dollar = opened or other, dollar or other
                    puts, may_put = self._edits(inner)
                    inserts, inserting = inserts or puts, inserting or may_put
                    if outputs and inner.strip():
                        pending.append(Evaluated(inner, False))
                        if self._stored().returns_value(inner):
                            found = True
                            sources.add(-1)
                elif match["name"]:
                    names.append(match["name"])
            for name in names:
                if name not in seen:
                    seen.add(name)
                    if (any(self._risky) and self._is_open_to_any(name)) or (
                        name in self._variables.globs and self._stored().returns_value("*")
                    ):
                        found = True
                        sources.add(-1)
                        opened = opened or self._shows_bracket()
                    is_set = name in self._read or name in self._given
                    opened, dollar = opened or is_set, dollar or is_set
                    pending.extend(self._texts_of(name))
                    names.extend(self._other_names.get(name, ()))
        bracket, sign = self._joins if len(sources) > 1 else (False, False)
        inserts = inserts or (inserting and dollar) or (-1 in sources and self._inserts_somewhere())
        return _Behind(found, opened or bracket, dollar or sign, inserts)

    def _replaces(self, parameter: str) -> tuple[bool, bool]:
        """Whether the inside of ``${...}`` puts a ``$`` into the text, and whether it puts in a text from elsewhere."""
        new = _NEW_TEXT.match(self._shown_in(parameter))
        put = (new["new"] or new["other"] or "") if new else ""
        return _INSERTED.search(put) is not None, NAME in put or OUTPUT in put

    def _edits(self, command: str) -> tuple[bool, bool]:
        """Whether a program in *command* puts a ``$`` into its output, and whether it can take one from a variable."""
        shown = self._shown_in(command)
        return _PUTS_IN.search(shown) is not None, NAME in command and _EDITS.search(shown) is not None

    def _inserts_somewhere(self) -> bool:
        """Whether any part of the command puts a ``$`` into a text that later comes back from a file."""
        if self._inserting is None:
            parts = [*map(self._replaces, self._derived), *map(self._edits, self._variables.texts)]
            shown = "\n".join([*self._variables.texts, *self._variables.literals])
            brings = any(may_put for _, may_put in parts) and _WRITTEN_DOLLAR.search(shown) is not None
            self._inserting = brings or any(puts for puts, _ in parts)
        return self._inserting

    def _shows_bracket(self) -> bool:
        """Whether the command shows a ``[`` or an escape, which a variable such as ``BASH_REMATCH`` can hold."""
        if self._brackets is None:
            shown = [*self._variables.texts, *self._variables.literals, *self._documents]
            self._brackets = any(_OPENS.search(text.replace(END, "")) for text in shown)
        return self._brackets

    def _shown_in(self, text: str) -> str:
        """*text* as it was written, with the texts of its quoted parts behind it."""
        parts = [text, *(self._variables.literals[int(number)] for number in _LITERALS.findall(text))]
        return "\n".join(parts).translate(_AS_WRITTEN)

    def _passes_on(self, command: str) -> bool:
        """Whether the output of *command* has only the values and the texts that the command shows.

        A program that gets no value can print any text, and so can one that builds text from numbers.
        """
        if _MAKES_TEXT.search(TOKEN.sub("", self._shown_in(command))):
            return False
        for unit in _UNITS.split(TOKEN.sub(_as_operand, command)):
            is_fed = False
            for part in unit.split("|") if unit.strip() else ():
                is_fed = is_fed or _GIVEN in part
                program, *words = _PREFIXES.sub("", _HERE.sub(" ", part)).split() or [":"]
                operands = [word for word in words if word[0] != "-" and not word.isdigit() and word not in _NO_FILE]
                if len(operands) > _OPERANDS.get(program, 1_000 if is_fed else -1):
                    return False
                if "<" in _HERE.sub(" ", part) or (program == "tr" and any(_RANGE.search(word) for word in operands)):
                    return False
        return True

    def _names_in(self, word: Evaluated) -> list[str]:
        bare = TOKEN.sub(" ", word.text)
        homes = [name for mark, name in _HOMES.items() if mark in bare]
        if word.names:
            return [*homes, *_WORD.findall(bare), *re.findall(r"\$\{?([0-9@*])", bare)]
        subscripts = [name for part in _IN_BRACKETS.findall(bare) for name in _WORD.findall(part)]
        return [*homes, *subscripts, *(name for name in _WORD.findall(bare) if name in self._variables.functions)]

    def _is_open_to_any(self, name: str) -> bool:
        """Whether the variable *name* can hold each text that the command has used."""
        if _LAST_WORDS.fullmatch(name) or ((name in self._read or self._reads_unknown) and self._feeds()):
            return True
        return name in _POSITIONAL and any(DYNAMIC in held for held in self._variables.holds.get(name, ()))

    def _texts_of(self, name: str) -> list[Evaluated]:
        texts = [Evaluated(held, True) for held in self._variables.holds.get(name, ()) if held != COMPUTED]
        texts += [Evaluated(raw, False) for raw in self._given.get(name, ())]
        texts += [Evaluated(raw, True) for raw in self._loose]
        texts += [Evaluated(reference, True) for reference in self._references]
        body = self._variables.functions.get(name)
        return texts if body is None else [*texts, Evaluated(body, False)]

    def _stored(self) -> Channels:
        """The values that the command keeps in files. While it looks for them it knows of none."""
        if self._channels is None:
            self._channels = Channels(self._variables, self._derived, self._documents, lambda text: False)
            self._channels = Channels(self._variables, self._derived, self._documents, self._carries)
            self._is_settled = True
        return self._channels

    def _carries(self, text: str) -> bool:
        """Whether the command *text* gets a value. The here-documents belong to each one that writes or pipes."""
        given = [text, *(self._documents if ">" in text or "|" in text else ())]
        return self._walk([Evaluated(one, False) for one in given], outputs=True).value

    def _feeds(self) -> bool:
        """Whether a value can come in through a pipe, a here-document or another input."""
        if self._fed is not None or self._is_feeding:
            return self._fed or False
        self._is_feeding = True
        fed = self._finds_input()
        self._is_feeding = False
        self._fed = fed if fed or self._is_settled else None
        return fed

    def _finds_input(self) -> bool:
        texts = list(self._documents)
        for text in self._variables.texts:
            inputs = [match["word"] for match in _INPUT.finditer(text)]
            if _COPROCESS.search(text) or any(self._stored().returns_value(f"<{word}") for word in inputs):
                return True
            texts += inputs
            for match in _PIPE.finditer(text):
                before = text[: match.start()]
                texts.append(before if _ENDS_BLOCK.search(before) else re.split(r"[;&\n]|\|\|", before)[-1])
        return any(self._walk([Evaluated(text, False)], outputs=True).value for text in texts)
