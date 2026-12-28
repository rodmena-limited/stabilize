"""What the programs in a shell command print: digits only, a part of their input, or texts that they put in."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from typing import NamedTuple

from stabilize.tasks.shell_held import ALL_NAMES, ANY_SIGN, HIDES, NOTHING, Held, either, of_text

Words = Sequence[str | None]

CODES = re.compile(r"python[\d.]*|perl|ruby|node|nodejs|deno|bun|php|lua[\w.]*|tclsh|Rscript|julia|guile|emacs")
_DIGITS_ONLY = re.compile(r"(?:0-9|\[:digit:\]|\\n|[0-9.,\n ])+-?")
_KEEPS_DIGITS = re.compile(r"(?:-[Ernsu]+|s([/|,#])\[\^(?:0-9|\[:digit:\])[.,-]?\]\1\1g;?)")
_DIGIT_PATTERN = re.compile(r"\^?(?:(?:\[0-9\]|\[\[:digit:\]\]|\\\.|\[[.,:-]\])(?:\\?[+*?]|\\?\{\d*,?\d*\\?\})?)+\$?")
_STAT = re.compile(r"(?:%[sYXZihugabW]|[\d\s.,:-])+")
_DATE = re.compile(r"\+(?:%-?[sYymdeHMSjuwNFTRGVI]|[\d\s.,:/-])+")
_CURL_FORMAT = re.compile(r"(?:%\{(?:http_code|response_code|time_\w+|size_\w+|num_\w+)\}|\\n|[\d\s.,:-])+")
_CURL_PRINTS = re.compile(r"-\w*[DKivI]\w*|--(?:dump-header|config|trace|libcurl|include|head|next|verbose).*|-:")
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
_SAFE_SET = re.compile(r"(?:a-z|A-Z|0-9|\[:(?:lower|upper|digit|alpha|alnum|space|blank):\]|\\[nrt]|[^\\\[-])*-?")


class Options(NamedTuple):
    """The words of a program apart: the letters of its options, their words, and the other words by number."""

    letters: str
    long: tuple[str, ...]
    words: tuple[int, ...]
    others: tuple[int, ...]
    known: bool


def options(words: Words, with_word: str = "", with_word_long: Sequence[str] = ()) -> Options:
    """Take *words* apart. *with_word* are the letters of the options that have a word behind them."""
    letters, long, behind, others = "", [], [], []
    known, at, ended = True, 0, False
    while at < len(words):
        word = words[at]
        if word is None or ended or len(word) < 2 or word[0] != "-":
            known = known and (word is not None or ended)
            others.append(at)
        elif word == "--":
            ended = True
        elif word.startswith("--"):
            long.append(word)
            if word in with_word_long:
                at += 1
                behind.append(at)
        else:
            for number, letter in enumerate(word[1:], 2):
                letters += letter
                if letter in with_word:
                    if number == len(word):
                        at += 1
                        behind.append(at)
                    break
        at += 1
    return Options(letters, tuple(long), tuple(one for one in behind if one < len(words)), tuple(others), known)


def _grep(words: Words) -> bool:
    found = options(words, "emfABCd")
    files = len(found.others) - (0 if set("ef") & set(found.letters) else 1)
    if not found.known or files > 1 or set("dHrRlLnbTZ") & set(found.letters) or len(found.long) > ("--count" in words):
        return False
    if "c" in found.letters or "--count" in words:
        return True
    if "f" in found.letters or found.letters.count("e") > 1:
        return False
    at = found.words[0] if "e" in found.letters and found.words else found.others[0] if found.others else -1
    return "o" in found.letters and at >= 0 and _DIGIT_PATTERN.fullmatch(words[at] or "") is not None


def _tr(words: Words) -> bool:
    *flags, kept = words or [None]
    return set("".join(one or "?" for one in flags)) in ({*"-cd"}, {*"-Cd"}) and _matches(_DIGITS_ONLY, kept)


def _matches(pattern: re.Pattern[str], word: str | None) -> bool:
    return word is not None and pattern.fullmatch(word) is not None


def _sed(words: Words) -> bool:
    return bool(words) and all(_matches(_KEEPS_DIGITS, word) for word in words) and "s" in (words[-1] or "")[:1]


def _stat(words: Words) -> bool:
    forms = [words[at + 1] for at, word in enumerate(words[:-1]) if word in ("-c", "--format", "-f")]
    others = [word for word in words if word and word[0] == "-" and word not in ("-c", "--format", "-f", "-L", "--")]
    return len(forms) == 1 and not others and _matches(_STAT, forms[0])


def _date(words: Words) -> bool:
    return any(_matches(_DATE, word) for word in words)


def _curl(words: Words) -> bool:
    found = options(
        words, "owHdXuAebmFTxr", ("--output", "--write-out", "--header", "--data", "--request", "--max-time")
    )
    forms = [words[at + 1] for at, word in enumerate(words[:-1]) if word and re.fullmatch(r"-\w*w|--write-out", word)]
    files = [words[at + 1] for at, word in enumerate(words[:-1]) if word and re.fullmatch(r"-\w*o|--output", word)]
    files += [match[1] for word in words if word and (match := re.match(r"(?:-[a-zA-Z]*o|--output=)(.+)", word))]
    silent = bool(files) and not any(
        name is None or name == "-" or re.match(r"/dev/(?!null)|/proc", name) for name in files
    )
    if len(found.others) > 1 or found.letters.count("o") > 1:
        return False
    return (
        silent
        and len(forms) == 1
        and _matches(_CURL_FORMAT, forms[0])
        and not any(
            _CURL_PRINTS.fullmatch(word) for word in words if word and word not in forms and word.startswith("-")
        )
    )


def _jq(words: Words) -> bool:
    found = options(words, "", ())
    return bool(found.others) and not found.long and _matches(_JQ_COUNTS, words[found.others[0]])


def _awk(words: Words) -> bool:
    found = options(words, "Fv")
    program = words[found.others[0]] if found.others else None
    if program is None or not found.known or found.long or set(found.letters) - {"F"} or _sets_variable(words):
        return False
    return _AWK_COUNTS.fullmatch(program) is not None


def _sets_variable(words: Words) -> bool:
    """Whether a word such as ``ORS=text`` can give a variable to awk."""
    return any(word is None or re.match(r"[A-Za-z_]\w*=", word) for word in words[1:])


def _python(words: Words) -> bool:
    return len(words) > 1 and words[0] == "-c" and _matches(_PYTHON_COUNTS, words[1])


def _expr(words: Words) -> bool:
    return (len(words) == 3 and words[1] in tuple("+-*/%")) or (len(words) == 2 and words[0] == "length")


def _without(letters: str) -> Callable[[Words], bool]:
    def is_numeric(words: Words) -> bool:
        found = options(words)
        return found.known and not found.long and not set(letters) & set(found.letters)

    return is_numeric


_NUMERIC: dict[str, Callable[[Words], bool]] = {
    **dict.fromkeys(("grep", "egrep", "fgrep", "zgrep"), _grep), **dict.fromkeys(("awk", "gawk", "mawk", "nawk"), _awk),
    "tr": _tr, "sed": _sed, "gsed": _sed, "stat": _stat, "date": _date, "curl": _curl, "jq": _jq, "expr": _expr,
    "nproc": lambda words: True,
    "git": lambda words: words[:2] == ["rev-list", "--count"],
    "seq": _without("fs"), "pgrep": _without("alvd"), "pidof": _without("S"),
    "id": lambda words: words[:1] in (["-u"], ["-g"]) and not any(one is None or one[:1] == "-" for one in words[1:]),
}  # fmt: skip


def prints_digits(name: str, words: Words) -> bool:
    """Whether the program *name* prints only digits, blanks and signs such as ``.`` whatever it reads."""
    if name == "wc":
        found = options(words)
        return not found.others and not found.long
    if re.fullmatch(r"python[\d.]*", name):
        return _python(words)
    return name in _NUMERIC and _NUMERIC[name](list(words))


def reads_codes(name: str, words: Words) -> bool:
    """Whether the program *name* turns its input from another writing, such as ``base64`` or ``gzip``, into text."""
    if name == "iconv":
        found = [word for word in words if word is None or not re.fullmatch(r"-[fto]|-c|--", word)]
        names = [None if word is None else re.sub(r"\A(?:-[ft]|--\w+-code=)", "", word) for word in found]
        return not all(_matches(_KEEPS_ASCII, one) for one in names)
    if _DECODERS.fullmatch(name):
        return True
    return _DECODES_WITH_OPTION.fullmatch(name) is not None and any(
        word is None or _DECODING.fullmatch(word) for word in words
    )


def prints_field(name: str, words: Words) -> bool:
    """Whether the program prints one field of each line, as ``cut -f1`` and ``awk '{print $1}'`` do."""
    if name == "cut":
        found = options(words, "dfcb")
        attached = [re.fullmatch(r"-[a-z]*?f(.+)", word) for word in words if word]
        numbers = [words[at] or "1-" for at in found.words] + [match[1] for match in attached if match]
        is_one = "f" in found.letters and not {"c", "b"} & set(found.letters) and not found.long
        return is_one and not any(re.search(r"\d[,-]|-\d", number) for number in numbers)
    if name in ("awk", "gawk", "mawk", "nawk"):
        found = options(words, "F")
        marks = [words[at] for at in found.words] + [word[2:] for word in words if word and re.match(r"-F.", word)]
        is_field = len(found.others) > 0 and not found.long and _matches(_AWK_FIELD, words[found.others[0]])
        is_field = is_field and all(_matches(_AWK_SEPARATOR, mark) for mark in marks)
        return is_field and not any(re.match(r"[A-Za-z_]\w*=", word or "a=") for word in words[1:])
    return False


def keeps_names(words: Words) -> bool:
    """Whether ``cut`` with *words* takes fields apart where no name can go on."""
    marks = [words[at + 1] for at, word in enumerate(words[:-1]) if word == "-d"]
    marks += [word[2:] for word in words if word and re.match(r"-d.", word)]
    return prints_field("cut", words) and not any(mark is None or re.search(r"\w", mark) for mark in marks)


def _of_new_texts(texts: Sequence[str], codes: re.Pattern[str]) -> Held:
    if any(codes.search(text) for text in texts):
        return Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)
    return either(*(of_text(re.sub(r"\\([\s\S])", r"\1", text)) for text in texts))


def _of_tr(words: Words) -> Held:
    found = options(words)
    sets = [words[at] for at in found.others]
    if len(sets) < 2:
        return NOTHING if found.known and "d" in found.letters + "".join(found.long) else of_unknown(words)
    return of_text(sets[1] or "") if _matches(_SAFE_SET, sets[1]) else Held(signs=ANY_SIGN, open=True, names=ALL_NAMES)


def _of_sed(words: Words) -> Held:
    found = options(words, "efl")
    programs = [words[at] for at in (found.words or found.others[:1])]
    if not found.known or "f" in found.letters or any(program is None for program in programs):
        return of_unknown(words)
    texts = [str(program) for program in programs]
    if not all(_SED_SIMPLE.fullmatch(text) for text in texts):
        return _of_new_texts(texts, _SED_CODES)
    return _of_new_texts([match["new"] for text in texts for match in _SUBSTITUTES.finditer(text)], _SED_CODES)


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
