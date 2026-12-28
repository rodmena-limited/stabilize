"""What the variables of a shell command can hold.

``Variables`` takes the words of a command without their quotes, as ``shell_words`` collects them. It replaces each
expansion by the texts that the command itself, or its environment, gives to the variable. A text that the command
does not show becomes ``COMPUTED``.
"""

from __future__ import annotations

import itertools
import math
import re
import shutil
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

DYNAMIC = "\x02"
MASKED = "\x01"
PARENTHESIS = "\x03"
COMPUTED = "\x04"

NAME, END, VALUE, OUTPUT, LITERAL, SCOPE, TEST, DERIVED, DOCUMENT = (chr(0xE000 + number) for number in range(9))
PRIVATE = re.compile("[\x01-\x04\ue000-\ue00f]")

NAMING = "declare|typeset|local|export|readonly|unset|read|mapfile|readarray|getopts|vared"
BUILTINS = f"{NAMING}|let|integer|nameref|float|printf|test|wait|compgen|complete"
RUNNERS = ("eval", "trap", "source", "su", "flock", "script", "parallel", "watch", "at", "batch", "chmod")
PROMPTS = ("PS0", "PS1", "PS2", "PS3", "PS4", "BASH_ENV", "ENV", "MAILPATH")
_WORDS = (*BUILTINS.split("|"), *RUNNERS, "command", "builtin", "alias", "[", "[[", ".")
_SHELL = re.compile(r"(?:\S*/)?(?:\w*sh|busybox)[-.\d]*")
_NAMES_ELEMENT = re.compile(rf"(?:^|\s)\w+[\[{TEST}]")
_OPTION = re.compile(r"-{0,2}|-[A-Za-z]{1,6}|[A-Za-z]{1,3}")
ORDINARY = "Q"
LONGEST, _LIMIT, _DEPTH, _CALLS = 200, 128, 8, 500
_SEPARATORS = ",:;.+=@%_/|"

VARIABLE = re.compile(rf"{NAME}(?:(?P<name>[A-Za-z_]\w*|[0-9@*])|{MASKED}|[?$!#-])?{END}?")
TOKEN = re.compile(
    rf"{VARIABLE.pattern}|(?P<kind>[{VALUE}{OUTPUT}{LITERAL}{SCOPE}{DERIVED}{DOCUMENT}])(?P<index>[0-9]+){END}|{END}"
)
_INNER = re.compile(rf"[{OUTPUT}{SCOPE}]([0-9]+){END}")
_BEFORE = rf"(?:^|[\s;&|({{}}!{END}])"
_ASSIGNMENT = re.compile(
    rf"{_BEFORE}(?P<name>[A-Za-z_]\w*)(?:\[[^\]\s]*\]|{TEST}[^\s=]*(?:=[^\s=]+)*[\]{MASKED}]{END}*)?(?P<more>\+?)="
    rf"(?P<value>\({SCOPE}[0-9]+{END}\)|[^\s;&|()<>]*)",
    re.MULTILINE,
)
_DECLARED = re.compile(r"(?:\A|[({}!]|(?<![\w-])(?:then|do|else)(?=\s))\s*(?:declare|typeset|local|export|readonly)\s")
_SETS_NAME = re.compile(r"\s[A-Za-z_]\w*\+?=[^\s]*\Z")
_NAMED_BY_PARTS = re.compile(rf"{END}[^\s;&|=]*=")
_SURE = re.compile(
    rf"(?:\A|(?<=[;\n]))\s*(?:[A-Za-z_]\w*=(?:\({SCOPE}[0-9]+{END}\)|[^\s;&|()<>]*)[ \t]*)+(?=[;\n]|&&|\Z)"
)
_NESTED = re.compile(
    r"(?:^|[;&|(\n]|(?<![\w-])(?:then|do|else|\}))[ \t]*(?P<close>fi|done|esac|\})(?![\w-])"
    r"|(?<![\w-])(?:if|do|case)(?![\w-])|\{"
)
_LOADS = re.compile(r"(?<![\w.-])(?:source|eval|\.)(?=\s)")
_FORGETS = re.compile(r"(?<![\w-])(?:unset|local|declare|typeset|nameref|vared)(?![\w-])")
_LOOP = re.compile(
    rf"{_BEFORE}(?:for|select)\s+(?P<name>[A-Za-z_]\w*)(?:\s+in\s(?P<words>[^;\n]*)|\s*(?=;|\n|do\b))", re.MULTILINE
)
_GLOB = re.compile(r"[*?]")
_SET = re.compile(rf"{_BEFORE}set\s(?P<words>[^;&|\n]*)", re.MULTILINE)
_FUNCTION = re.compile(
    rf"(?P<name>[^\s;&|(){{}}={END}]+){END}?\s*\({SCOPE}(?P<inside>[0-9]+){END}\)"
    r"|(?<![\w-])function\s+(?P<other>[^\s;&|(){}]+)"
)
_REDIRECTION = re.compile(r"[0-9]*(?:<<<|<<-?|<>|>>|>\||[<>])&?[ \t]*\S*")
_ALL_ARGUMENTS = re.compile(rf"(?:{END}*{NAME}[@*]{END}*\s*)+")
_SHIFT = re.compile(r"(?<![\w-])shift(?![\w-])(?:[ \t]+(?P<count>[^\s;&|]+))?")
_LOOP_BODY = re.compile(r"(?:^|[;&|(\n]|\})[ \t]*(?P<close>done)(?![\w-])|(?<![\w-])do(?![\w-])")
FILLED = re.compile(
    rf"(?:^|[\s;&|({{}}!]){END}*(?:(?:read|mapfile|readarray|getopts|wait)\s|printf\s+(?:--\s+)?{END}*-v)(?P<words>[^;&|\n<]*)",
    re.MULTILINE,
)
_COMMAND = re.compile(r"[^;&|\n]+")
_PRINTS_NAME = re.compile(
    r"\s*(?:command\s+-v|which|type\s+-p|(?P<echo>echo))\s+(?P<name>[\w./+][\w./+-]*)\s*(?:2>\s*/dev/null\s*)?"
)
CHANGING = ("_", "REPLY", "OPTARG", "MAPFILE", "COPROC", "BASHPID", "RANDOM", "OLDPWD", "PWD", "DIRSTACK")
_POSITIONAL = "0123456789@*"
_UNKNOWN = re.compile(f"[{DYNAMIC}{COMPUTED}]")
_UNSEEN = re.compile(f"[{DYNAMIC}{COMPUTED}{ORDINARY}]")


def _matters(text: str) -> bool:
    """Whether *text* can be a part of a word that makes a shell evaluate a variable."""
    words = _UNKNOWN.sub("", text).split()
    return (
        not words
        or _NAMES_ELEMENT.search(text) is not None
        or any(
            _OPTION.fullmatch(word) or _SHELL.fullmatch(word) or any(word in known for known in (*_WORDS, *PROMPTS))
            for word in words
        )
    )


def _shortened(text: str) -> str:
    return text if len(text) <= LONGEST * 5 else f"{text[: LONGEST * 5]} {COMPUTED} {COMPUTED}"


def _distinct(texts: Iterable[str]) -> Sequence[str]:
    """The texts that matter, and one mark for all the others."""
    kept: dict[str, None] = {}
    for text in texts:
        if not text or _matters(text):
            kept[text] = None
        elif any(not _UNKNOWN.sub("", word) for word in text.split()):
            kept["".join(mark for mark in (COMPUTED, DYNAMIC) if mark in text)] = None
        else:
            kept[ORDINARY + (DYNAMIC if _UNKNOWN.search(text) else "")] = None
    return list(kept)


def _open_blocks(before: str, marks: re.Pattern[str]) -> int:
    """How many of the compound commands that *marks* finds in *before* are still open at its end."""
    depth = 0
    for match in marks.finditer(before):
        depth = depth + 1 if match["close"] is None else max(0, depth - 1)
    return depth


def _block_end(text: str, start: int) -> int:
    """Where the compound command that begins at *start* ends."""
    depth = 0
    for match in _NESTED.finditer(text, start):
        depth = depth + 1 if match["close"] is None else depth - 1
        if depth <= 0:
            return match.end()
    return len(text)


def _calls_of(name: str) -> re.Pattern[str]:
    return re.compile(rf"{_BEFORE}{re.escape(name)}{END}?(?P<words>[ \t][^;&|\n]*)?(?=[;&|\n}})]|\Z)", re.MULTILINE)


def _dropped_words(text: str, bodies: Mapping[str, str]) -> int:
    """How many words the command can remove with ``shift`` before it uses the rest."""
    count = 0
    for match in _SHIFT.finditer(text):
        if _open_blocks(text[: match.start()], _LOOP_BODY) or not (match["count"] or "1").isdigit():
            return sys.maxsize
        count += int(match["count"] or 1)
    called = {name: {other for other in bodies if _calls_of(other).search(body)} for name, body in bodies.items()}
    for _ in called:
        for names in called.values():
            names.update(*(called[name] for name in tuple(names)))
    recursive = any(name in names for name, names in called.items())
    return sys.maxsize if count and recursive else count


class Variables:
    """The variables of a command.

    *closed* holds the bodies of its substitutions and groups, and *opened* the rest of the command. *values* are
    the texts of the placeholders, *literals* those of the quoted strings with a space, and *defaults* the texts
    in ``${name:=text}``.
    """

    def __init__(
        self,
        closed: Sequence[str],
        opened: str,
        values: Sequence[str],
        literals: Sequence[str],
        defaults: Iterable[tuple[str, str]],
        env: Mapping[str, str],
    ) -> None:
        self.closed = closed
        self.texts = [*closed, opened]
        self._values = values
        self.literals = literals
        self.functions: dict[str, str] = {}
        self.segments: dict[str, list[str]] = {}
        self._sure: dict[str, int] = {}
        self._shown = ""
        self._nameless = True
        self._separators: dict[int, str] = {}
        self._seen: dict[tuple[str, int, int, bool, bool], Sequence[str]] = {}
        self.holds: dict[str, list[str]] = {"0": ["sh"]}
        self.globs: set[str] = set()
        self._assign("\n".join(self.texts), defaults)
        self._env = {name: PRIVATE.sub(MASKED, str(value)) for name, value in env.items() if name not in CHANGING}
        for name, value in self._env.items():
            self._hold(name, value)

    def _hold(self, name: str, *texts: str) -> None:
        self.holds.setdefault(name, []).extend(texts)

    def lines(self) -> str:
        """The commands with the texts of their variables, one spelling in each line."""
        first = self._lines()
        if any(_NAMED_BY_PARTS.search(text) for text in self.texts):
            for match in _ASSIGNMENT.finditer(first):
                self._hold(match["name"], match["value"])
        self._shown = "\n".join([*self.texts, *self.literals])
        self._nameless = re.search(rf"{_UNKNOWN.pattern}\+?=", first) is not None
        self._fill(f"{self._shown}\n{first}")
        self._follow_arguments()
        self._find_separators()
        if _FORGETS.search(first) is None:
            self._find_sure()
        return self._lines()

    def _lines(self) -> str:
        self._seen = {}
        self.segments = {}
        lines: dict[str, None] = {}
        places = self._places()
        for number, text in enumerate(self.texts):
            for match in _COMMAND.finditer(text):
                place = places[number] if number < len(self.closed) else match.start()
                spelled = [
                    text for empty in (True, False) for text in self._spellings(match.group(), place, empty=empty)
                ]
                self.segments.setdefault(match.group(), []).extend(spelled)
                lines.update(dict.fromkeys(spelled))
        return "\n".join(lines)

    def _places(self) -> list[int]:
        """Where each inner text stands in the outermost one, or -1 when that is not known."""
        places = [-1] * len(self.closed)
        last = len(self.closed)
        for number in range(last, -1, -1):
            for match in _INNER.finditer(self.texts[number]):
                if int(match[1]) < number:
                    places[int(match[1])] = match.start() if number == last else places[number]
        return places

    def _assign(self, text: str, defaults: Iterable[tuple[str, str]]) -> None:
        for match in _ASSIGNMENT.finditer(text):
            earlier, value = self.holds.setdefault(match["name"], []), match["value"]
            scope = re.match(rf"\({SCOPE}([0-9]+){END}", value)
            value = self.closed[int(scope[1])] if scope else value
            earlier.append(earlier[-1] + (" " if scope else "") + value if match["more"] and earlier else value)
            earlier.extend(value.split() if scope else ())
            if scope and _GLOB.search(value):
                self.globs.add(match["name"])
        for name, default in defaults:
            self._hold(name, default)
        for match in _LOOP.finditer(text):
            if _GLOB.search(match["words"] or ""):
                self.globs.add(match["name"])
            self._hold(match["name"], *([f"{NAME}@{END}"] if match["words"] is None else match["words"].split()))

    def _fill(self, text: str) -> None:
        """Take the names that ``read`` and its relatives fill."""
        for match in FILLED.finditer(text):
            for name in re.findall(r"[A-Za-z_]\w*", match["words"]):
                self._hold(name, COMPUTED, "")

    def _follow_arguments(self) -> None:
        """Give ``$1`` and ``$@`` the words behind ``set`` and behind the functions of the command."""
        shown = "\n".join(self.texts)
        text = f"{shown}\n{self._lines()}"
        calls = [match["words"] for match in _SET.finditer(text)]
        bodies: dict[str, str] = {}
        for match in _FUNCTION.finditer(text):
            if match["inside"] is not None and self.closed[int(match["inside"])].strip():
                continue
            name = match["name"] or match["other"].replace(END, "")
            bodies[name] = bodies.get(name, "") + text[match.end() : _block_end(text, match.end())]
        self.functions = bodies
        for name in bodies:
            found = [used["words"] or "" for used in _calls_of(name).finditer(text)]
            calls.extend(found or [f"{COMPUTED} {COMPUTED}"])
        calls = [_REDIRECTION.sub("", words) for words in dict.fromkeys(calls)]
        calls = [words for words in dict.fromkeys(calls) if _ALL_ARGUMENTS.fullmatch(words.strip()) is None]
        dropped = _dropped_words(shown, bodies)
        if any(_GLOB.search(words) for words in calls):
            self.globs.update(_POSITIONAL)
        for words in calls if len(calls) <= _CALLS else [*calls[:_CALLS], f"{COMPUTED} {COMPUTED}"]:
            given = words.split()
            given = given[1:] if given[:1] == ["--"] else given
            for start in range(1 + min(dropped, len(given))):
                for number, word in enumerate(given[start : start + 9], 1):
                    self._hold(str(number), word)
                if _ALL_ARGUMENTS.fullmatch(" ".join(given[start:])) is None:
                    self._hold("@", " ".join(given[start:]))
                    self._hold("*", " ".join(given[start:]))
        for name in _POSITIONAL:
            self.holds[name] = list(dict.fromkeys(self.holds.get(name, [""])))

    def _find_separators(self) -> None:
        """Note the characters that the command puts into ``IFS``."""
        for held in self.holds.get("IFS", ()):
            for text in self._spellings(held, -1, empty=False, depth=1):
                separators = PRIVATE.sub("", text) + (_SEPARATORS if _UNSEEN.search(text) else "")
                self._separators.update((ord(char), " ") for char in separators if not char.isspace())

    def _find_sure(self) -> None:
        """Note the variables that hold one of their texts for sure, with the place where that begins."""
        filled = {name for name, texts in self.holds.items() if COMPUTED in texts}
        self._sure = {name: -1 for name, value in self._env.items() if value and name not in filled}
        text = self.texts[-1]
        for run in _SURE.finditer(text):
            if _open_blocks(text[: run.end()], _NESTED):
                continue
            for match in _ASSIGNMENT.finditer(run.group()):
                if match["name"] not in filled:
                    self._sure.setdefault(match["name"], run.start() + match.end())

    def _is_never_set(self, name: str) -> bool:
        """Whether the command only reads the variable *name*, and nothing else can set it."""
        if self._nameless or name == "_" or name != name.lower() or not name.isidentifier():
            return False
        mention = rf"(?<![\w{NAME}{END}]){name}(?![\w{NAME}{VALUE}{OUTPUT}])"
        return re.search(f"{mention}|{_LOADS.pattern}", self._shown) is None

    def _spellings(self, text: str, place: int, *, empty: bool, depth: int = 0) -> Sequence[str]:
        parts: list[Sequence[str]] = []
        last = 0
        declared = _DECLARED.search(text) if depth == 0 else None
        for match in TOKEN.finditer(text):
            parts.append((text[last : match.start()],))
            options = self._options(match, place, depth, empty=empty)
            if declared and _SETS_NAME.search(text, declared.end() - 1, match.start()):
                options = [option.replace(" ", MASKED) for option in options]
            parts.append(options)
            last = match.end()
        parts.append((text[last:],))
        spellings = [_shortened("".join(words)) for words in itertools.islice(itertools.product(*parts), _LIMIT)]
        if math.prod(len(part) for part in parts) > _LIMIT:
            spellings.append(_shortened("".join(part[0] if len(part) == 1 else COMPUTED for part in parts)))
        return spellings

    def _options(self, match: re.Match[str], place: int, depth: int, *, empty: bool) -> Sequence[str]:
        kind, index = match["kind"], match["index"]
        if kind == VALUE:
            return (self._values[int(index)],)
        if kind == LITERAL:
            return (self.literals[int(index)],) if depth else ("",)
        if kind == OUTPUT:
            return self._printed(self.closed[int(index)], empty=empty)
        if kind in (SCOPE, DERIVED, DOCUMENT) or not match.group().startswith(NAME):
            return ("",)
        name = match["name"]
        if name is None:
            return (MASKED,)
        if name not in self.holds and name in _POSITIONAL:
            return (match.group(),)
        if name not in self.holds:
            return ("" if empty or self._is_never_set(name) else COMPUTED,)
        return self._texts_of(name, place, depth, empty=empty)

    def _texts_of(self, name: str, place: int, depth: int, *, empty: bool) -> Sequence[str]:
        """What the variable *name* holds at *place*."""
        since = self._sure.get(name)
        missing = empty and (since is None or since > place)
        if depth == _DEPTH:
            return ("" if missing else COMPUTED,)
        inside = since - 1 if since is not None and since > 0 else -1
        key = (name, inside, depth, empty, missing)
        if key not in self._seen:
            texts = dict.fromkeys(
                text
                for held in self.holds[name]
                for text in self._spellings(held.replace(MASKED, " "), inside, empty=empty, depth=depth + 1)
            )
            if self._separators:
                texts.update(dict.fromkeys([text.translate(self._separators) for text in texts]))
            self._seen[key] = _distinct([*texts, *([""] if missing else [])])
        return self._seen[key]

    def _printed(self, command: str, *, empty: bool) -> Sequence[str]:
        """What a substitution puts into the command."""
        programs = [program for part in command.split("||") if (program := _PRINTS_NAME.fullmatch(part))]
        if not programs or len(programs) != command.count("||") + 1:
            return ("",) if empty or not command.strip() else (COMPUTED,)
        found = any(program["echo"] or self._exists(program["name"]) for program in programs)
        return [*(program["name"] for program in programs), *([] if found else [""])]

    def _exists(self, program: str) -> bool:
        return program in _WORDS or shutil.which(program, path=self._env.get("PATH")) is not None
