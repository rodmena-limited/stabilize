"""What the programs in a shell command print: digits only, a part of their input, or texts that they put in."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from stabilize.tasks.shell_held import ALL_NAMES, ANY_SIGN, HIDES, NOTHING, Held, either, of_text
from stabilize.tasks.shell_names import ANY, NUMBER
from stabilize.tasks.shell_options import MANY, Options, Words, options

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

CODES = re.compile(r"python[\d.]*|perl|ruby|node|nodejs|deno|bun|php|lua[\w.]*|tclsh|Rscript|julia|guile|emacs")
NOT_NUMBERS = frozenset(("nan", "inf", "NAN", "INF"))
_DIGITS_ONLY = re.compile(r"(?:0-9|\[:digit:\]|\\n|[0-9.,\n ])+-?")
_KEEPS_DIGITS = re.compile(r"s([/|,#])\[\^(?:0-9|\[:digit:\])[.,-]?\]\1\1g;?")
_DIGIT_PATTERN = re.compile(r"\^?(?:(?:\[0-9\]|\[\[:digit:\]\]|\\\.|\[[.,:-]\])(?:\\?[+*?]|\\?\{\d*,?\d*\\?\})?)+\$?")
_STAT = re.compile(r"(?:%[sYXZihugabW]|[\d\s.,:-])+")
_DATE = re.compile(r"\+(?:%-?[sYymdeHMSjuwNFTRGVI]|[\d\s.,:/-])+")
_CURL_FORMAT = re.compile(r"(?:%\{(?:http_code|response_code|time_\w+|size_\w+|num_\w+)\}|\\n|[\d\s.,:-])+")
_COUNTS_CORES = re.compile(r"--all|--ignore=\d+")
_FILE = re.compile(r"/dev/null|(?!-\Z|/dev/|/proc|.*[" + ANY + NUMBER + r"]|.*/(?:fd|std))[\s\S]+")
_GIT_COUNTS = re.compile(
    r"--(?:all|branches|tags|remotes|merges|no-merges|first-parent|left-only|right-only|left-right|cherry-pick)?"
    r"|--(?:since|until|after|before|author|committer|grep|max-count|skip)=[\s\S]*|-n?\d+"
)
_JQ_COUNTS = re.compile(r"(?:[\w.\[\]\s\"?-]*\|)*\s*(?:length|tonumber)\s*|(?:\[[^\]\[,]*\]|[\w.\[\]]*)\s*\|\s*length")
_PYTHON_COUNTS = re.compile(r"(?:import sys;?\s*)?print\(len\([\w.\[\]]*(?:\(\))?(?:\.split\(\))?\)\)")
_AWK_TEXT = r"(?:/(?:[^/\\\n]|\\.)+/|\"[^\"\\\n]*\")"
_AWK_FIELD_OR_NUMBER = r"(?:N[RF]|FNR|length\b(?:\(\$?\w*\))?|int\(\$?\w+\)|\d+|\$\d+|\$NF)"
_AWK_PATTERN = rf"(?:BEGIN|END|!?{_AWK_TEXT}|{_AWK_FIELD_OR_NUMBER}[ \t]*(?:[<>]=?|[!=]=|!?~)[ \t]*(?:\d+|{_AWK_TEXT}))"
_AWK_NUMBER = r"(?:N[RF]|FNR|length\b(?:\(\$?\w*\))?|int\(\$?\w+\)|\d+|[a-z]\w*(?:[ \t]*[-+*/][ \t]*(?:\d+|[a-z]\w*))?)"
_AWK_FORMAT = r"\"(?:%-?\d*(?:\.\d+)?[dfiu]|\\n|[\d\s.,:-])+\""
_AWK_STATEMENT = (
    rf"(?:(?:print|printf[ \t]*{_AWK_FORMAT}[ \t]*,)[ \t]+{_AWK_NUMBER}(?:[ \t]*,[ \t]*{_AWK_NUMBER})*"
    r"|[a-z]\w*(?:\+\+|--)"
    rf"|[a-z]\w*[ \t]*(?:=[ \t]*(?:\d+|N[RF])|[-+*/]=[ \t]*{_AWK_FIELD_OR_NUMBER}))"
)
_AWK_COUNTS = re.compile(
    rf"(?:\s*(?:{_AWK_PATTERN}[ \t]*)?\{{\s*{_AWK_STATEMENT}(?:\s*[;\n]\s*{_AWK_STATEMENT})*[\s;]*\}}[ \t]*;?)+\s*"
)
_AWK_FIELD = re.compile(rf"\s*(?:{_AWK_PATTERN}\s*)?\{{\s*print\s*\$(?:\d+|NF)\s*;?\s*\}}\s*")
_AWK_SEPARATOR = re.compile(r"(?:[^\w\[\\]|\\[tn|.])+")
_SUBSTITUTES = re.compile(
    r"(?<![A-Za-z])(?P<how>s|y|tr)(?P<mark>[/|,#@!:~%])(?:\\[\s\S]|(?!(?P=mark))[^\\])*(?P=mark)"
    r"(?P<new>(?:\\[\s\S]|(?!(?P=mark))[^\\])*)(?P=mark)"
)
_SED_SIMPLE = re.compile(
    r"(?:\s*(?:\d+|\$|/(?:[^/\\]|\\.)*/)?(?:,(?:\d+|\$|/(?:[^/\\]|\\.)*/))?!?\s*"
    r"(?:s([/|,#@!:~%])(?:\\.|(?!\1)[^\\])*\1(?:\\.|(?!\1)[^\\])*\1[gpiI\d]*|[pdqDGHNPhgnx=])\s*(?:;|\n|\Z))+"
)
_SED_CODES = re.compile(r"\\(?:x|o|d\d|c)")
_TEXT_CODES = re.compile(r"\\(?:x|u|U|o|c|N|[0-7])")
_STRINGS = re.compile(r"\"((?:[^\"\\\n]|\\.)*)\"|'((?:[^'\\\n]|\\.)*)'")
_INNER = re.compile(r"\\\([^()]*\)")
_MAKES_CHARACTERS = re.compile(
    r"String\.from|\bpack\b|@\w+|\btr\s*[^\w\s/,'\"]|\.tr\b|maketrans|translate|\by\s*[{(\[<]"
)
_DECODERS = re.compile(
    r"uudecode|rot13|caesar|gunzip|zcat|zless|zmore|bunzip2|bzcat|unxz|xzcat|unlzma|lzcat|unzstd|zstdcat|unlz4|lz4cat"
    r"|gpg2?|age|openssl|dc|mimencode|ascii2uni|recode|hex2bin|unhex|funzip|unpigz"
)
_DECODES_WITH_OPTION = re.compile(r"g?base(?:32|58|64|nc)|basez|xxd|gzip|pigz|bzip2|xz|lzma|zstd|lz4|brotli|qprint")
_DECODING = re.compile(r"-[a-zA-Z0-9]*[dDr][a-zA-Z0-9]*|--(?:d|r|un).*")
_KEEPS_ASCII = re.compile(
    r"(?:utf-?8|latin-?\d|iso-?8859\S*|(?:cp|windows-?)125\d|(?:us-)?ascii)(?://\w+)*", re.IGNORECASE
)
_JOINS = re.compile(r"[+%*]|join|format|replace|sub\b|\[::|\bf[\"']|concat|\$\w|\\")
_BUILDS = re.compile(r"\|\||concat|substr|\bchar\(")
_AWK_JOINS = re.compile(
    r"printf|getline|substr|sub\(|\b(?:for|while|do|[OF]FS|[OR]?RS)\b|print[^;}\n]*(?:[\"',]|\$[^;}\n]*\$|\w\()"
)
_LEAVES_TEXT = re.compile(r"(?:\\[nrt]|[\s\"',.%]|\[:(?:space|blank|cntrl):\])+|\w")
_SAFE_SET = re.compile(r"(?:a-z|A-Z|0-9|\[:(?:lower|upper|digit|alpha|alnum|space|blank):\]|\\[nrt]|[^\\\[-])*-?")


def _matches(pattern: re.Pattern[str], word: str | None) -> bool:
    return word is not None and pattern.fullmatch(word) is not None


def _programs(found: Options, words: Words) -> list[str | None]:
    """The programs or patterns that ``sed`` and ``grep`` get: those behind ``-e``, or their first other word."""
    return found.texts("e") if "e" in found.letters else [words[at] for at in found.others[:1]]


def _grep(found: Options, words: Words) -> bool:
    letters = set(found.letters)
    patterns = _programs(found, words)
    files = len(found.others) - ("e" not in letters)
    if files > 1 or found.mixed or letters & set("dDHrRlLnbTZuUf"):
        return False
    return "c" in letters or ("o" in letters and len(patterns) == 1 and _matches(_DIGIT_PATTERN, patterns[0]))


def _tr(found: Options, words: Words) -> bool:
    is_kept = set(found.letters) in ({*"cd"}, {*"Cd"}) and len(found.others) == 1
    return is_kept and _matches(_DIGITS_ONLY, words[found.others[0]])


def _sed(found: Options, words: Words) -> bool:
    programs = _programs(found, words)
    return set(found.letters) <= set("Ernsue") and len(programs) == 1 and _matches(_KEEPS_DIGITS, programs[0])


def _stat(found: Options, words: Words) -> bool:
    return found.letters.count("c") == 1 and not found.mixed and _matches(_STAT, found.texts("c")[0])


def _date(found: Options, words: Words) -> bool:
    return len(found.others) == 1 and not found.mixed and _matches(_DATE, words[found.others[0]])


def _curl(found: Options, words: Words) -> bool:
    forms, files = found.texts("w"), found.texts("o")
    is_silent = len(forms) == len(files) == 1 and all(_matches(_FILE, one) for one in (*files, *found.texts("D")))
    return is_silent and len(found.others) + found.letters.count("U") == 1 and _matches(_CURL_FORMAT, forms[0])


def _jq(found: Options, words: Words) -> bool:
    return bool(found.others) and _matches(_JQ_COUNTS, words[found.others[0]])


def _awk(found: Options, words: Words) -> bool:
    return _is_awk(_AWK_COUNTS, found, words)


def _is_awk(form: re.Pattern[str], found: Options, words: Words) -> bool:
    """Whether awk gets one program of the *form* and no word such as ``ORS=text`` that gives it a variable."""
    others = [words[at] for at in found.others]
    is_set = any(word is None or re.match(r"[A-Za-z_]\w*=", word) or word[:1] == ANY for word in others[1:])
    return set(found.letters) <= {"F"} and bool(others) and not is_set and _matches(form, others[0])


def _expr(words: Words) -> bool:
    return MANY not in words and (
        (len(words) == 3 and words[1] in tuple("+-*/%")) or (len(words) == 2 and words[0] == "length")
    )


def _git(words: Words) -> bool:
    return list(words[:2]) == ["rev-list", "--count"] and all(
        word is not None and word != MANY and (word[:1] not in ("-", ANY) or _GIT_COUNTS.fullmatch(word))
        for word in words[2:]
    )


def _with_letters(letters: str) -> Callable[[Options, Words], bool]:
    return lambda found, words: set(found.letters) <= set(letters)


_NUMERIC: dict[str, Callable[[Options, Words], bool]] = {
    **dict.fromkeys(("grep", "egrep", "fgrep", "zgrep"), _grep), **dict.fromkeys(("awk", "gawk", "mawk", "nawk"), _awk),
    "tr": _tr, "sed": _sed, "gsed": _sed, "stat": _stat, "date": _date, "curl": _curl, "jq": _jq,
    "wc": lambda found, words: not found.others, "seq": _with_letters("w." + "0123456789"),
    "pgrep": _with_letters("cfinoxuUGgPts"), "pidof": _with_letters("sxcqo"),
}  # fmt: skip
_BY_WORDS: dict[str, Callable[[Words], bool]] = {
    "expr": _expr, "nproc": lambda words: all(_matches(_COUNTS_CORES, word) for word in words), "git": _git,
    "id": lambda words: words[:1] in (["-u"], ["-g"]) and not any(one is None or one[:1] == "-" for one in words[1:]),
}  # fmt: skip


def prints_digits(name: str, words: Words) -> bool:
    """Whether the program *name* prints only digits, blanks and signs such as ``.`` whatever it reads."""
    if re.fullmatch(r"python[\d.]*", name):
        return len(words) > 1 and words[0] == "-c" and _matches(_PYTHON_COUNTS, words[1])
    if name in _BY_WORDS:
        return _BY_WORDS[name](list(words))
    found = options(name, words)
    return name in _NUMERIC and found.known and _NUMERIC[name](found, words)


def writes_files(name: str, words: Words) -> bool:
    """Whether an option of ``curl`` or ``time`` names a file that the program writes."""
    letters = {"curl": "oD", "time": "o"}.get(name, "")
    given = options(name, words).given
    return any(letter in letters and text != "/dev/null" for letter, _, text in given) or any(
        name == "curl" and letter == "T" for letter, _, _ in given
    )


def own_names(name: str, words: Words) -> frozenset[str]:
    """The names in the texts that the program *name* prints by itself, such as ``nan`` for a number."""
    if name in ("awk", "gawk", "mawk", "nawk", "seq"):
        return NOT_NUMBERS
    if name == "jq":
        return frozenset(("null", "true", "false"))
    if name == "date":
        return frozenset(("N",)) if any(word is None or "N" in word for word in words) else frozenset()
    found = options(name, words)
    if tells_of_binary_files(name, words):
        return frozenset(("Binary", "file", "matches", "standard", "input"))
    shown = {"head": "v", "tail": "v", "strings": "f", "grep": "HlL", "egrep": "HlL", "fgrep": "HlL", "zgrep": "HlL"}
    if name == "wc":
        return frozenset(("total",)) if len(found.others) > 1 or not found.known else frozenset()
    if name not in shown or (
        found.known and set(found.letters).isdisjoint(shown[name]) and not (len(found.others) > 1 and "-" in words)
    ):
        return frozenset()
    return frozenset(("standard", "input"))


def tells_of_binary_files(name: str, words: Words) -> bool:
    """Whether ``grep`` can print a sentence with the name of a file that is not text, as it does before 3.5."""
    if name not in ("grep", "egrep", "fgrep", "zgrep"):
        return False
    found = options(name, words)
    return not found.known or set(found.letters).isdisjoint("cqlL")


def reads_codes(name: str, words: Words) -> bool:
    """Whether the program *name* turns its input from another writing, such as ``base64`` or ``gzip``, into text."""
    if name == "iconv":
        found = [word for word in words if word is None or not re.fullmatch(r"-[fto]|-c|--", word)]
        names = [None if word is None else re.sub(r"\A(?:-[ft]|--\w+-code=)", "", word) for word in found]
        return not all(_matches(_KEEPS_ASCII, one) for one in names)
    if _DECODERS.fullmatch(name):
        return True
    return _DECODES_WITH_OPTION.fullmatch(name) is not None and any(
        word is None or ANY in word or word == MANY or _DECODING.fullmatch(word) for word in words
    )


def prints_field(name: str, words: Words) -> bool:
    """Whether the program prints one field of each line, as ``cut -f1`` and ``awk '{print $1}'`` do."""
    found = options(name, words)
    if name == "cut":
        numbers = [text or "1-" for text in found.texts("f")]
        is_one = found.known and "f" in found.letters and set(found.letters) <= set("dfsz")
        return is_one and not any(re.search(r"\d[,-]|-\d", number) for number in numbers)
    if name in ("awk", "gawk", "mawk", "nawk"):
        is_field = found.known and _is_awk(_AWK_FIELD, found, words)
        return is_field and all(_matches(_AWK_SEPARATOR, mark) for mark in found.texts("F"))
    return False


def keeps_names(words: Words) -> bool:
    """Whether ``cut`` with *words* takes fields apart where no name can go on."""
    marks = options("cut", words).texts("d")
    return prints_field("cut", words) and not any(mark is None or re.search(r"\w", mark) for mark in marks)


def _of_new_texts(texts: Sequence[str], codes: re.Pattern[str]) -> Held:
    if any(codes.search(text) for text in texts):
        return Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)
    return either(*(of_text(re.sub(r"\\([\s\S])", r"\1", text)) for text in texts))


def _of_tr(words: Words) -> Held:
    found = options("tr", words)
    sets = [words[at] for at in found.others]
    if len(sets) < 2:
        return NOTHING if found.known and "d" in found.letters else of_unknown(words)
    return of_text(sets[1] or "") if _matches(_SAFE_SET, sets[1]) else Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)


def _of_sed(words: Words) -> Held:
    found = options("sed", words)
    programs = _programs(found, words)
    if not found.known or "f" in found.letters or any(program is None for program in programs):
        return of_unknown(words)
    texts = [str(program) for program in programs]
    if not all(_SED_SIMPLE.fullmatch(text) for text in texts):
        return _of_new_texts(texts, _SED_CODES)
    return _of_new_texts([match["new"] for text in texts for match in _SUBSTITUTES.finditer(text)], _SED_CODES)


def joins_parts(name: str, words: Words, *, of_part: bool) -> bool:
    """Whether the program *name* can put parts of its input beside each other, or beside texts of its own.

    With *of_part* its input is a part of a text already, and the lines of it can be more parts.
    """
    found = options(name, words)
    texts = [words[at] for at in found.others]
    if name == "tr":
        return of_part or len(texts) != 1 or not _matches(_LEAVES_TEXT, texts[0]) or "c" in found.letters.lower()
    if name == "cut":
        return "O" in found.letters or any(text is None or "," in text for text in found.texts("cbf"))
    if name.endswith("grep"):
        return "o" in found.letters
    if name in ("sed", "gsed"):
        programs = [program or "" for program in _programs(found, words)]
        news = [match["new"] for program in programs for match in _SUBSTITUTES.finditer(program)]
        is_joined = any(len(re.findall(r"\\\d|(?<!\\)&", new)) > 1 or re.search(r"[A-Za-z_<]", new) for new in news)
        is_long = any(not is_simple_sed(program) or re.search(r"[GHx]|/g", program) for program in programs)
        return is_joined or is_long or not programs or None in _programs(found, words)
    if name in ("awk", "gawk", "mawk", "nawk"):
        return any(text is None or _AWK_JOINS.search(text) for text in texts[:1]) or "f" in found.letters
    if name in ("jq", "yq", "mlr") or CODES.fullmatch(name):
        return any(word is None or (_JOINS.search(word) and _STRINGS.search(word)) for word in words)
    if name in ("paste", "join", "fmt", "column"):
        return True
    return any(_BUILDS.search(word or "") for word in words)


def is_simple_sed(program: str) -> bool:
    """Whether a program of ``sed`` only replaces, prints and deletes text."""
    return _SED_SIMPLE.fullmatch(program) is not None


def of_code(words: Words) -> Held:
    """What the strings in the code of another program can put into its output."""
    code = "\n".join(word or "" for word in words)
    if HIDES.search(code):
        return Held(signs=ANY_SIGN, open=True, names=ALL_NAMES, hidden=True)
    if _MAKES_CHARACTERS.search(code):
        return Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)
    if any(match["how"] != "s" and not _SAFE_SET.fullmatch(match["new"]) for match in _SUBSTITUTES.finditer(code)):
        return Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)
    texts = [one or other for one, other in _STRINGS.findall(_INNER.sub(" ", code))]
    held = _of_new_texts([*texts, *(match["new"] for match in _SUBSTITUTES.finditer(code))], _TEXT_CODES)
    return held._replace(names=ALL_NAMES if _JOINS.search(code) and texts else held.names)


def of_unknown(words: Words) -> Held:
    held = either(*(of_text(word or "") for word in words))
    return Held(signs=ANY_SIGN, open=True, names=ALL_NAMES) if "\\" in held.signs else held


def inserted(name: str, words: Words) -> Held:
    """What the program *name* can put into its output by its own words."""
    if name == "tr":
        return _of_tr(words)
    if name in ("sed", "gsed"):
        return _of_sed(words)
    if name in ("awk", "gawk", "mawk", "nawk", "jq", "yq", "mlr") or CODES.fullmatch(name):
        return of_code([word for word in words if word is None or not re.match(r"-F.", word)])
    return of_unknown(words)
