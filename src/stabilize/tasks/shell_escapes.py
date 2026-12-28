"""The backslash escapes that bash reads in ``$'...'``, ``printf``, ``echo -e`` and ``${name@E}``."""

from __future__ import annotations

import re

_ESCAPE = re.compile(
    r"\\(?:(?P<octal>[0-7]{1,3})|x(?P<hex>[0-9A-Fa-f]{1,2})|x\{(?P<braced>[0-9A-Fa-f]*)\}?"
    r"|u(?P<short>[0-9A-Fa-f]{1,4})|U(?P<long>[0-9A-Fa-f]{1,8})|c(?P<control>\\\\|[\s\S])|(?P<other>[\s\S]))"
)
_LETTERS = dict(zip("abeEfnrtv\\'\"?", "\a\b\x1b\x1b\f\n\r\t\v\\'\"?", strict=True))
_ZERO_OCTAL = re.compile(r"\\0([0-7]{3})")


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


def decoded_once(text: str) -> list[str]:
    r"""What *text* becomes when its escapes are read once, without NUL characters.

    ``\0101`` is one character for ``echo -e`` and two for ``$'...'``.
    """
    if "\\" not in text:
        return []
    spelled = dict.fromkeys((text, _ZERO_OCTAL.sub(r"\\\1", text)))
    return [_ESCAPE.sub(_character, one).replace("\0", "") for one in spelled]
