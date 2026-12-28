"""The backslash escapes that bash reads in ``$'...'``, ``printf``, ``echo -e`` and ``${name@E}``."""

from __future__ import annotations

import re
import unicodedata
from html import unescape

_ESCAPE = re.compile(
    r"\\(?:(?P<octal>[0-7]{1,3})|x(?P<hex>[0-9A-Fa-f]{1,2})|x\{(?P<braced>[0-9A-Fa-f]*)\}?"
    r"|u(?P<short>[0-9A-Fa-f]{1,4})|U(?P<long>[0-9A-Fa-f]{1,8})|c(?P<control>\\\\|[\s\S])|(?P<other>[\s\S]))"
)
_LETTERS = dict(zip("abeEfnrtv\\'\"?", "\a\b\x1b\x1b\f\n\r\t\v\\'\"?", strict=True))
_ZERO_OCTAL = re.compile(r"\\0([0-7]{3})")
_NUMBERED = re.compile(r"\\[0-7xuU\\]")
_PERCENT = re.compile(r"%([0-9A-Fa-f]{2})")
_SPARE = re.compile(r"[\w\s.,:;+*/=!&|^~?@#%$-]*")
_PLAIN = re.compile(r"[\w\s.,:;+*/<>=!&|^~?@#%-]*")
_QUOTING = re.compile(r"\\\n?|['\"]")
_BEGINS = re.compile(r"\$[({\[]|`|[<>]\(")
_TIMES, _LONGEST = 3, 50_000


def _character(match: re.Match[str]) -> str:
    if match["octal"]:
        return chr(int(match["octal"], 8) & 0xFF)
    if match["hex"] or match["braced"] is not None:
        return chr(int(match["hex"] or match["braced"] or "0", 16) & 0xFF)
    if match["short"] or match["long"]:
        code = int(match["short"] or match["long"], 16)
        return chr(code) if code < 0x110000 else "\ufffd"
    if match["control"]:
        return "\x7f" if match["control"] == "?" else chr(ord(match["control"][0].upper()[0]) & 0x1F)
    return _LETTERS.get(match["other"], match.group())


def without_escapes(text: str) -> str:
    """*text* between ``$'`` and ``'`` as bash reads it. A NUL character ends it."""
    return _ESCAPE.sub(_character, text).partition("\0")[0]


def readings(text: str) -> list[str]:
    r"""*text*, and what it can become when a command decodes its escapes, up to three times.

    ``\0101`` is one character for ``echo -e`` and two for ``$'...'``. A long text with escapes counts as
    ``$([``, the worst that it can become.
    """
    if _NUMBERED.search(text) is None:
        return [text]
    if len(text) > _LONGEST:
        return [text, "$(["]
    found = {text: None}
    latest = [text]
    for _ in range(_TIMES):
        spelled = [form for one in latest for form in (one, _ZERO_OCTAL.sub(r"\\\1", one)) if "\\" in one]
        latest = [read for read in dict.fromkeys(_ESCAPE.sub(_character, one) for one in spelled) if read not in found]
        found.update(dict.fromkeys(latest))
    return list(found)


def _changed_forms(text: str) -> list[str]:
    """The readings of *text*, also with codes such as ``%24`` and ``&#36;`` decoded and wide characters as ASCII."""
    decoded = _PERCENT.sub(lambda match: chr(int(match[1], 16)), text)
    plain = text if text.isascii() else unicodedata.normalize("NFKC", text)
    texts = dict.fromkeys((text, decoded, unescape(text) if "&" in text else text, plain))
    return [form for one in texts for form in readings(one)]


def can_hide_command(text: str, *, changed: bool) -> bool:
    """Whether *text* is a command once its quotes and backslashes are gone.

    With *changed* it counts when it has the first and a later part of a command, with any characters between them.
    """
    forms = _changed_forms(text)
    if any(_BEGINS.search(_QUOTING.sub("", form)) for form in forms):
        return True
    return changed and any("$" in form and _SPARE.fullmatch(form) is None for form in forms)


def can_end_command(text: str) -> bool:
    """Whether *text* can hold the rest of a command whose ``$`` or backquote comes from somewhere else."""
    return any(_PLAIN.fullmatch(form) is None for form in _changed_forms(text))


def can_open_subscript(text: str) -> bool:
    return any("[" in form for form in _changed_forms(text))
