r"""What a text of a shell command can hold, and whether a value in it can become a command.

A shell runs a command inside a text that it evaluates when the text holds a ``$`` with a bracket behind it, or a
backquote. The characters can come from a value, from the command, or from codes such as ``\x24``.
"""

from __future__ import annotations

import re
import unicodedata
from html import unescape
from typing import TYPE_CHECKING, NamedTuple

from stabilize.tasks.shell_escapes import decoded_once

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence

SIGNS = "$`\\({[<>%&"
BREAKS = ";|)'\"\n#"
DIGIT = "0"
EVERY = "*"
ANY_SIGN = frozenset(SIGNS + BREAKS + DIGIT)
ALL_NAMES = frozenset({EVERY})
OTHER_LETTERS = "\ue020"
_NAME = re.compile(r"[A-Za-z_]\w*", re.ASCII)
_LETTERS = re.compile(r"\w+", re.ASCII)
_LONGEST, _MOST, SHORT = 50_000, 60, 6
HIDES = re.compile(
    r"b(?:ase)?(?:16|32|45|58|64|85)(?!\w*encode)|a85|atob|xxd|openssl|un(?:pack|hex)|uudecode|fromhex|hex2bin|rot_?13"
    r"|decode(?!URI|_?url|_json|\(\)|\([\"']utf-?8[\"']\))(?<!json_decode)|codecs|inflate|decompress|z(?:lib|cat|std)"
    r"|gzip|bz2|lzma|pickle|marshal|crypt|chr\b|\bord\b|\bchar|%c|fromC\w+|implode|\bbytes",
    re.IGNORECASE,
)
_NUMBER = re.compile(r"\s*[-+]?\d*(?:[.,:/ -]\d+){0,2}\s*")
_BEGINS = re.compile(r"[$`]|[<>]\W*\(")
_ENDS_WITH_SIGN = re.compile(r"[<>]\W*\Z")
_PERCENT = re.compile(r"%([0-9A-Fa-f]{2})")
_PLAIN = re.compile(r"[\w\s.,:;+*/=!|^~?@#%'\"-]*")
_WORD = re.compile(r"[\w@%+=:,./-]*")
_WRITES = re.compile(r"\\(?!\n)|'[^']*[$`][^']*'|\$['\"\s]|\$\Z|@[A-Za-z]\}|%b")
_CUTS = re.compile(
    r"\$\{[^}\s]*(?::(?![-=?+])|[%#/])|=~|(?<![\w-])(?:cut|g?sed|[gmn]?awk|tr|head|tail|dd|fold|expr|[ef]?grep|read|mapfile"
    r"|readarray|perl|python[\d.]*|ruby|node|php|jq|od|xxd|split)(?![\w-])"
)


class Held(NamedTuple):
    """What a text can hold.

    *keys* names the values that it can contain, whole or in parts. *edited* says that a command took such a value
    apart or put parts together, and *decoded* that codes in it were read after that. *signs* are the special
    characters that come from the command, *names* the names in its texts, or ``EVERY`` for names that it puts
    together, and *open* stands for a text from elsewhere. *hidden* says that a value was read as another writing, such
    as ``base64`` or the numbers of characters, so that the text can be any text. *made* says that a program changed a
    text of the command, which is not known then, and *loose* that a number can stand behind a name. *cut* says that
    it is a part of a text from elsewhere, and *joined* that such a part stands beside another text. *built* says that
    the other text is a value.
    """

    keys: frozenset[str] = frozenset()
    edited: bool = False
    decoded: bool = False
    signs: frozenset[str] = frozenset()
    open: bool = False
    names: frozenset[str] = frozenset()
    hidden: bool = False
    made: bool = False
    loose: bool = False
    cut: bool = False
    joined: bool = False
    built: bool = False


NOTHING = Held()
OPEN = Held(open=True)


def names_in(text: str) -> frozenset[str]:
    """The names in *text*, and those that it has in small or capital letters: the sign for kelvin becomes a ``k``."""
    forms = [text] if text.isascii() else [text, text.lower(), text.upper(), unicodedata.normalize("NFKC", text)]
    return frozenset(name for form in forms for name in _NAME.findall(form))


def of_text(text: str) -> Held:
    signs = frozenset(char for char in SIGNS + BREAKS if char in text)
    if any(char.isdigit() for char in text):
        signs |= {DIGIT}
    if len(text) > _LONGEST:
        return Held(signs=signs, open=True, names=ALL_NAMES)
    return Held(signs=signs, names=names_in(text) | (frozenset() if text.isascii() else {OTHER_LETTERS}))


def either(*held: Held) -> Held:
    """What a text holds that is one of several texts."""
    found = [one for one in held if one != NOTHING]
    if len(found) < 2:
        return found[0] if found else NOTHING
    return Held(
        frozenset().union(*(one.keys for one in found)),
        any(one.edited for one in found),
        any(one.decoded for one in found),
        frozenset().union(*(one.signs for one in found)),
        any(one.open for one in found),
        frozenset().union(*(one.names for one in found)),
        any(one.hidden for one in found),
        any(one.made for one in found),
        any(one.loose for one in found),
        any(one.cut for one in found),
        any(one.joined for one in found),
        any(one.built for one in found),
    )


def together(*held: Held) -> Held:
    """What a text holds that is made of several texts."""
    result = either(*held)
    if result.cut:
        is_joined = result.joined or sum(one.open for one in held) > 1 or any(map(_is_own, held))
        is_built = any(one.cut and not one.keys for one in held) and any(one.keys and not one.open for one in held)
        result = result._replace(joined=is_joined, built=result.built or is_built)
    return result._replace(edited=True) if sum(bool(one.keys) for one in held) > 1 else result


def _is_own(held: Held) -> bool:
    """Whether a text from the command or a value can give a part of a text from elsewhere the rest of a command."""
    return not held.open and bool(held.names or held.keys or "<" in held.signs)


def cut(held: Held) -> Held:
    """*held* when a command takes one part out of it."""
    return held._replace(cut=True) if held.open and not held.cut else held


def repeated(held: Held) -> Held:
    """Several texts behind each other that each hold *held*. Two names can become one."""
    names = held.names | ALL_NAMES if held.names else held.names
    return held._replace(edited=bool(held.keys), names=names, joined=held.joined or held.cut)


def edited(held: Held) -> Held:
    """*held* when a command takes parts out of it or puts parts together."""
    is_own = bool(held.names) or held.open
    names = ALL_NAMES if is_own else held.names
    return held._replace(edited=bool(held.keys), names=names, made=held.made or is_own, cut=held.cut or held.open)


def decoded(held: Held, *, web: bool = False) -> Held:
    """*held* behind a command that reads codes. With *web* these can be codes such as ``%24`` and ``&#36;``.

    A code that begins in the text of the command can end in a value. The backslash stays in *signs* for that.
    """
    coded = "\\" in held.signs or (web and not held.signs.isdisjoint("%&"))
    whole = not held.keys or not held.signs.isdisjoint(("$", DIGIT)) or (web and "&" in held.signs)
    return held._replace(
        decoded=held.decoded or held.edited or bool(held.keys and (web or coded)),
        signs=ANY_SIGN if coded and whole else held.signs | {"\\", *BREAKS} if coded else held.signs,
        open=held.open or (coded and not held.keys),
        names=ALL_NAMES if coded else held.names,
        made=held.made or coded,
    )


def is_value(held: Held) -> bool:
    """Whether a text is one of the values as it stands."""
    return bool(held.keys) and held == Held(held.keys)


def shapes(text: str) -> Sequence[str]:
    """*text* and everything that it can become when codes in it are read, any number of times."""
    found = {text: None}
    latest = [text]
    while latest:
        new: list[str] = []
        for one in latest:
            forms = [*decoded_once(one), _PERCENT.sub(lambda match: chr(int(match[1], 16)), one)]
            if "&" in one:
                forms.append(unescape(one))
            if not one.isascii():
                forms.append(unicodedata.normalize("NFKC", one))
            new += [form for form in forms if form not in found]
            found.update(dict.fromkeys(new))
        latest = list(dict.fromkeys(new))
        if len(found) > _MOST or (len(found) > 1 and len(text) > _LONGEST):
            return [text, "$("]
    return list(found)


def _has_codes(value: str, signs: frozenset[str]) -> bool:
    """Whether *value* holds the beginning of a code and, in it or in *signs*, digits for its rest."""
    begins = min((value.find(mark) for mark in "\\%&" if mark in value), default=-1)
    return begins >= 0 and (DIGIT in signs or _ends_a_code(value))


def _ends_a_code(text: str) -> bool:
    """Whether the digits of *text* are enough for a code of ``$`` or of a backquote, such as 24, 044, 36, 60 and 96."""
    return "4" in text or ("6" in text and any(digit in text for digit in "039"))


def risky_names(environment: Mapping[str, str]) -> frozenset[str]:
    """The variables of the *environment* that hold a command, or the name of another one that does."""
    risky = {name for name, text in environment.items() if "$" in text or "`" in text}
    while more := {name for name, text in environment.items() if name not in risky and names_one(text, risky)}:
        risky |= more
    return frozenset(risky)


def names_one(text: str, risky: Collection[str]) -> bool:
    return not names_in(text).isdisjoint(risky)


def _is_part(value: str, risky: frozenset[str]) -> bool:
    return any(part in name for part in {*_LETTERS.findall(value), *names_in(value)} for name in risky)


def can_run(value: str, held: Held, others: str, risky: frozenset[str] = frozenset()) -> bool:
    """Whether *value* can become a command in an evaluated text that holds *held*, beside the values *others*.

    *risky* are the variables of the environment that hold a command. The value can name one of them, or be a part of
    its name.
    """
    makes = held.hidden or (held.decoded and "\\" in held.signs)
    if held.names and _is_part(value, risky):
        return True
    if _NUMBER.fullmatch(value) and (not makes or len(value + others) <= SHORT):
        return False
    if held.hidden:
        return True
    forms = shapes(value) if held.decoded or "\\" in value else [value]
    if any(_BEGINS.search(form) for form in forms):
        return True
    if risky and (held.edited or held.decoded or any(names_one(form, risky) for form in forms)):
        return True
    signs = held.signs | {sign for sign in SIGNS if sign in others}
    if any(char.isdigit() for char in others):
        signs |= {DIGIT}
    if "`" in signs or ("$" in signs and not signs.isdisjoint("({")):
        return True
    if (held.open or "(" in signs) and any(_ENDS_WITH_SIGN.search(form) for form in forms):
        return True
    if (held.open or not signs.isdisjoint("$\\")) and any(sign in form for form in forms for sign in "({"):
        return True
    if held.decoded and "\\" in signs and any(_ends_a_code(form + others) for form in forms):
        return True
    return held.decoded and _has_codes(value, signs)


def may_become_a_command(values: Mapping[str, str], exposed: Sequence[Held], risky: frozenset[str]) -> list[str]:
    """The keys of the values that can become a command in one of the evaluated texts *exposed*."""
    found: dict[str, None] = {}
    for held in dict.fromkeys(exposed):
        for key in sorted(held.keys):
            others = "".join(values[other] for other in held.keys if other != key)
            if key not in found and can_run(values[key], held, others, risky):
                found[key] = None
    return list(found)


def is_plain(value: str, command: str, risky: frozenset[str] = frozenset()) -> bool:
    """Whether *value* is harmless in a command that the task cannot read.

    Such a command can also make the name of one of the *risky* variables out of it.
    """
    if risky and _LETTERS.search(value):
        return False
    if len(value) <= SHORT and _NUMBER.fullmatch(value):
        return True
    if HIDES.search(command) or ("\\" in command and _ends_a_code(value)):
        return False
    if _NUMBER.fullmatch(value):
        return True
    if _has_codes(value, frozenset()) or not _PLAIN.fullmatch(value):
        return False
    return _WORD.fullmatch(value) is not None or not (_WRITES.search(command) or _CUTS.search(command))
