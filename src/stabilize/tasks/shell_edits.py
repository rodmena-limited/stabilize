r"""The parts of a shell command that remove, replace or join characters of a text.

A value such as ``$-(id)`` is no command for a shell. It becomes one when the command takes the ``-`` out, or when
it puts the parts in front of and behind the ``-`` side by side.
"""

from __future__ import annotations

import re

_QUOTING = re.compile(r"\\+\n?|['\"]")
_WORD = r"(?<![\w.-])"
_KEEPS = re.compile(
    rf"{_WORD}g?awk(?:\s+-F\s*\S+)?\s+(['\"])(?:END\s*)?\{{\s*print\s+(?:\\?\$\w+|N[RF]|length(?:\(\$0\))?)\s*;?\s*\}}\1"
    rf"|{_WORD}tr\s+(?:-s\s+)?(['\"]?)[^\s'\"$`-][^\s'\"$`]*\2"
    r"\s+(['\"]?)(?: |\\[nt]|(?:A-Z|a-z|0-9)+|\w+|-|\[:(?:upper|lower):\])"
    r"\3(?=[\s;&|)<]|\Z)"
    rf"|{_WORD}tr\s+-(?:cd|dc)\s+(['\"]?)(?:0-9|\[:digit:\])(?:\.|\\n)*\4(?=[\s;&|)<]|\Z)"
    rf"|{_WORD}sed\s+(?:-[Er]\s+)?(['\"])s([/|,#])\[\^0-9.?\][*+]?\6\6g\5(?=[\s;&|)<]|\Z)"
    rf"|{_WORD}python[\d.]*\s+-c\s+(['\"])import sys\s*[;\n]\s*print\(len\(sys\.(?:argv\[1\]|stdin\.read\(\))\)\)\7"
)
_PROGRAMS = re.compile(
    rf"{_WORD}(?:tr|sed|[gmn]?awk|paste|xargs|rev|col|column|colrm|fmt|pr|iconv|uconv|recode|dd|ed|ex|vim?|m4|envsubst|join"
    r"|dos2unix|unix2dos|lynx|w3m|pandoc|xmllint|xmlstarlet|yq|mlr|c?split|busybox|toybox)(?![\w-])"
    r"|replace|unquote|gsub|unescape|strip|translate"
)
_CODE = re.compile(
    rf"{_WORD}(?:python[\d.]*|perl|ruby|node|deno|bun|php|lua[\w.]*|tclsh|Rscript|julia|guile|emacs)"
    r"(?:\s+-(?![ceErnpl-]+\b)[\w-]+)*(?:\s+-(?!m\b)[\w-]*|\s*<|\s*(?=[;&|)\n]|\Z)|\s+eval\s)"
)
_JQ_EDITS = re.compile(
    r"\bsub\b|join|split|\badd\b|\+|plode|trim|@|\\|reduce|foreach|scan|capture|match|tojson|(?<=\s)-(?!-)\w*j|\$__"
)
_JQ = re.compile(rf"{_WORD}jq\s(?:'[^']*'|\"(?:[^\"\\]|\\.)*\"|[^'\";&\n])*", re.DOTALL)
_CUTS = re.compile(rf"{_WORD}cut\s[^;&|\n]*(?:-\w*[cb]\s*[\d-]+,|--[ocb])")
_REPLACES = re.compile(r"\$\{[^}/]*/|\w\s*\+=|\w\[[^\]\n]*\]\+=")
_SIDE_BY_SIDE = re.compile(r"(?:\$(?:\w+|[@*])|[)}`])[$`({]")
_ONE_TEXT = re.compile(r"\$\*|\$\{\*|\[\*\]")
_SEPARATES = re.compile(r"(?<!\w)IFS=")
_FORMATTED = re.compile(rf"{_WORD}printf\s+(?:-v\s*\S+\s+)?(?:--\s+)?(?P<words>[^;&|\n]*)")
_UNFINISHED = re.compile(r"%[-\w.*' #+]*[a-zA-Z)](?:\\0+|\\x00)*\Z")
_ADJACENT = re.compile(r"%[-\d.*' #+]*[a-zA-Z]%")
_FORMAT = re.compile(r"'(?P<single>[^']*)'|\"(?P<double>[^\"]*)\"|(?P<bare>\S+)")
_WITHOUT_END = re.compile(rf"(?:{_WORD}echo\s+-\w*n|\\c|{_WORD}(?:head|tail)\s[^;&|\n]*-\w*c)(?P<words>[^;&|\n]*)")
_NEXT = re.compile(r"\s*(?:[;&\n]|\|\|)\s*\S|[^;&|\n]*>>")
_REPEATS = re.compile(r"(?<![\w-])(?:for|while|until|select|function)(?![\w-])|\w\s*\(\s*\)|\bfind\b|\bparallel\b")


def _prints_together(command: str) -> bool:
    """Whether the command prints one text directly behind another."""
    ends = [match.end() for match in _WITHOUT_END.finditer(command)]
    for match in _FORMATTED.finditer(command):
        form = _FORMAT.match(match["words"])
        if form is None:
            continue
        text = form["single"] or form["double"] or form["bare"] or ""
        if _ADJACENT.search(text) or re.search(r"[$`{]", text):
            return True
        if _UNFINISHED.search(text):
            ends.append(match.end())
            others = match["words"][form.end() :].split()
            if len(others) > 1 or any(other[0] in "$`" or "@" in other or "*" in other for other in others):
                return True
    if len(ends) > 1 or any(_NEXT.match(command, end) for end in ends):
        return True
    return bool(ends) and _REPEATS.search(command) is not None


def changes_text(command: str, spellings: str) -> bool:
    """Whether *command* can remove, replace or join characters of a value.

    *spellings* holds the command with the texts of its variables in their places. A program that is not known here
    counts as one that passes a text on as it is.
    """
    others = _KEEPS.sub(" ", command)
    bare = _QUOTING.sub("", others)
    if any(pattern.search(text) for pattern in (_PROGRAMS, _CODE, _CUTS) for text in (others, bare)):
        return True
    shown = set(_PROGRAMS.findall(_QUOTING.sub("", command)))
    if any(name not in shown for name in _PROGRAMS.findall(spellings)):
        return True
    if (
        any(_JQ_EDITS.search(one) for one in _JQ.findall(others))
        or _REPLACES.search(bare)
        or _SIDE_BY_SIDE.search(bare)
    ):
        return True
    return _prints_together(others) or (_SEPARATES.search(bare) is not None and _ONE_TEXT.search(bare) is not None)
