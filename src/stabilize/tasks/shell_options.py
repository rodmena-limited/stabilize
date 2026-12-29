"""The options of the programs in a shell command, as far as the task knows them.

A program that gets an option which is not listed here counts as a program that can do everything.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import NamedTuple

MANY = "\ue013"
Words = Sequence[str | None]


class Syntax(NamedTuple):
    """The options of a program.

    *flags* are the letters that stand alone, *with_word* those that take the next word or the rest of their own, and
    *with_rest* those that take only the rest of their own. *long* lists ``name:letter`` for the long form of a letter,
    ``name`` for an option without a word, ``name=`` for one with a word and ``name==`` for one with two. *in_front*
    says that the program reads no option behind its first other word.
    """

    flags: str = ""
    with_word: str = ""
    with_rest: str = ""
    long: str = ""
    in_front: bool = False


class Options(NamedTuple):
    """The words of a program apart.

    *given* holds the letter, the number and the text of each word of an option, and *others* the numbers of the words
    that belong to no option. *listed* says that the task knows every option, and *certain* that each word whose text
    is not known is one word and no option. *mixed* says that an option stands behind another word.
    """

    letters: str
    given: tuple[tuple[str, int, str | None], ...]
    others: tuple[int, ...]
    listed: bool
    certain: bool
    mixed: bool

    @property
    def known(self) -> bool:
        return self.listed and self.certain

    def texts(self, letter: str) -> list[str | None]:
        return [text for one, _, text in self.given if one == letter]


_NUMBERS = "0123456789"
_READS_ITS_WORDS = ("awk", "gawk", "mawk", "nawk", "tr", "seq")
_GREP = Syntax(
    "cqivwxyEFGPaoshHnbrRlLzTUuZ" + _NUMBERS,
    "emfABCdD",
    long="count:c regexp:e file:f max-count:m only-matching:o ignore-case:i no-ignore-case quiet:q silent:q"
    " no-messages:s invert-match:v word-regexp:w line-regexp:x line-number:n byte-offset:b with-filename:H"
    " no-filename:h after-context:A before-context:B context:C color colour color=never color=auto colour=never"
    " colour=auto files-with-matches:l files-without-match:L recursive:r dereference-recursive:R include= exclude="
    " exclude-dir= exclude-from= null:Z null-data:z text:a extended-regexp:E fixed-strings:F basic-regexp:G"
    " perl-regexp:P line-buffered binary-files= directories:d devices:D initial-tab:T",
)
_SED = Syntax(
    "nrEsuz", "efl", "i",
    "expression:e file:f in-place:i line-length:l quiet:n silent:n null-data:z posix regexp-extended:E separate:s"
    " unbuffered:u sandbox follow-symlinks binary",
)  # fmt: skip
_AWK = Syntax("", "Fvf", long="field-separator:F assign:v file:f", in_front=True)
_CURL = Syntax(
    "sSfLkgG46N", "owmXHduAebTFrxUD",
    long="output:o dump-header:D write-out:w max-time:m request:X header:H data:d data-raw= data-binary="
    " data-urlencode= form:F user:u user-agent:A referer:e cookie:b upload-file:T range:r proxy:x url:U"
    " connect-timeout= retry= retry-delay= retry-max-time= retry-connrefused retry-all-errors compressed fail:f"
    " fail-with-body:f silent:s show-error:S location:L location-trusted:L insecure:k get:G no-buffer:N globoff:g"
    " ipv4:4 ipv6:6 cacert= capath= cert= key= resolve= http1.0 http1.1 http2 tlsv1.2 tlsv1.3 proto= max-redirs="
    " unix-socket= noproxy= limit-rate= json= oauth2-bearer= basic digest path-as-is no-progress-meter ssl-reqd"
    " url-query= no-keepalive",
)  # fmt: skip
SYNTAX: Mapping[str, Syntax] = {
    **dict.fromkeys(("grep", "egrep", "fgrep", "zgrep"), _GREP), **dict.fromkeys(("sed", "gsed"), _SED),
    **dict.fromkeys(("awk", "gawk", "mawk", "nawk"), _AWK), "curl": _CURL,
    "cat": Syntax("nbsuvetAET", long="number:n number-nonblank:b squeeze-blank:s show-all:A show-ends:E"
                  " show-nonprinting:v show-tabs:T"),
    "tee": Syntax("aip", long="append:a ignore-interrupts:i output-error output-error=warn output-error=exit"
                  " output-error=warn-nopipe output-error=exit-nopipe"),
    "tac": Syntax("br", "s", long="before:b regex:r separator:s"),
    "head": Syntax("qvz" + _NUMBERS, "nc", long="lines:n bytes:c quiet:q silent:q verbose:v zero-terminated:z"),
    "tail": Syntax("fFqvzr" + _NUMBERS, "ncs", long="lines:n bytes:c quiet:q silent:q verbose:v zero-terminated:z"
                   " follow follow=name follow=descriptor retry sleep-interval:s pid= max-unchanged-stats="),
    "sort": Syntax("bdfgiMhnRrVcCmsuz", "ktSTo", long="ignore-leading-blanks:b dictionary-order:d ignore-case:f"
                   " general-numeric-sort:g ignore-nonprinting:i month-sort:M human-numeric-sort:h numeric-sort:n"
                   " random-sort:R reverse:r version-sort:V check:c merge:m output:o stable:s buffer-size:S"
                   " field-separator:t temporary-directory:T unique:u zero-terminated:z key:k parallel= sort="
                   " batch-size= random-source="),
    "uniq": Syntax("cdDiuz" + _NUMBERS, "fsw", long="count:c repeated:d all-repeated:D ignore-case:i unique:u"
                   " skip-fields:f skip-chars:s check-chars:w zero-terminated:z"),
    "nl": Syntax("p", "bdfhilnsvw", long="body-numbering:b section-delimiter:d footer-numbering:f header-numbering:h"
                 " line-increment:i join-blank-lines:l number-format:n no-renumber:p number-separator:s"
                 " starting-line-number:v number-width:w"),
    "sponge": Syntax("a"), "zcat": Syntax("fq"),
    "column": Syntax("tx", "sco", long="table:t separator:s output-width:c output-separator:o fillrows:x"),
    "cut": Syntax("snz", "dfcbO", long="delimiter:d fields:f characters:c bytes:b only-delimited:s complement:C"
                  " output-delimiter:O zero-terminated:z"),
    "tr": Syntax("cCdst", long="complement:c delete:d squeeze-repeats:s truncate-set1:t", in_front=True),
    "rev": Syntax("0", long="zero:0"),
    "fold": Syntax("bcs" + _NUMBERS, "w", long="bytes:b characters:c spaces:s width:w"),
    "fmt": Syntax("cstu" + _NUMBERS, "wpg", long="width:w prefix:p goal:g split-only:s uniform-spacing:u"
                  " tagged-paragraph:t crown-margin:c"),
    "paste": Syntax("sz", "d", long="serial:s delimiters:d zero-terminated:z"),
    "expand": Syntax("i" + _NUMBERS, "t", long="initial:i tabs:t"),
    "unexpand": Syntax("a" + _NUMBERS, "t", long="all:a first-only tabs:t"),
    "join": Syntax("iz", "12jotaev", long="ignore-case:i zero-terminated:z header check-order nocheck-order"),
    "comm": Syntax("123z", long="check-order nocheck-order zero-terminated:z"),
    "strings": Syntax("afo" + _NUMBERS, "nte", long="all:a print-file-name:f bytes:n radix:t encoding:e"),
    "jq": Syntax("rcMSeRnsja", long="raw-output:r compact-output:c monochrome-output:M sort-keys:S exit-status:e"
                 " raw-input:R null-input:n slurp:s join-output:j ascii-output:a tab indent= unbuffered arg=="
                 " argjson=="),
    "wc": Syntax("lcmwL", long="lines:l bytes:c chars:m words:w max-line-length:L"),
    "stat": Syntax("L", "c", long="format:c dereference:L"),
    "date": Syntax("uR", "dr", "I", "date:d reference:r utc:u universal:u iso-8601:I rfc-3339= rfc-email:R"),
    "seq": Syntax("w." + _NUMBERS, "fs", long="equal-width:w format:f separator:s", in_front=True),
    "pgrep": Syntax("cfinoxavl", "uUGgPtsFd"), "pidof": Syntax("sxcq", "oS"),
    "hostname": Syntax("sfdiIAy", long="short:s fqdn:f long:f domain:d ip-address:i all-ip-addresses:I all-fqdns:A"),
    "which": Syntax("as", long="all:a"),
    "env": Syntax("i0v", "uSCPa", long="ignore-environment:i null:0 unset:u chdir:C split-string:S argv0:a debug:v",
                  in_front=True),
    "timeout": Syntax("vfp", "ks", long="foreground:f preserve-status:p kill-after:k signal:s verbose:v",
                      in_front=True),
    "nice": Syntax(_NUMBERS, "n", long="adjustment:n", in_front=True),
    "stdbuf": Syntax("", "ioe", long="input:i output:o error:e", in_front=True),
    "setsid": Syntax("cfw", long="ctty:c fork:f wait:w", in_front=True),
    "sudo": Syntax("AbEHiknPSs", "ughpCDRTUrt", long="user:u group:g login:i shell:s non-interactive:n set-home:H"
                   " preserve-env stdin:S background:b chdir:D host:h prompt:p", in_front=True),
    "doas": Syntax("nsL", "uC", in_front=True), "time": Syntax("pvaq", "fo", in_front=True,
                                                               long="format:f output:o portability:p append:a"),
    "ionice": Syntax("t", "cnpPu", long="class:c classdata:n ignore:t pid:p", in_front=True),
    **dict.fromkeys(("nohup", "busybox", "toybox"), Syntax(in_front=True)), "chronic": Syntax("ve", in_front=True),
    "xargs": Syntax("0rtxpo", "InPLdEsa", "eil", in_front=True,
                    long="null:0 no-run-if-empty:r verbose:t exit:x interactive:p open-tty:o max-args:n max-procs:P"
                    " delimiter:d max-chars:s arg-file:a eof:e replace:i max-lines:l show-limits"),
    "flock": Syntax("sxeunoF", "wE", in_front=True, long="shared:s exclusive:x unlock:u nonblock:n nb:n timeout:w"
                    " wait:w conflict-exit-code:E close:o no-fork:F verbose"),
    "script": Syntax("aefq", "BcEIOomT", "t", long="append:a command:c echo:E flush:f force log-in:I log-out:O log-io:B"
                     " log-timing:T logging-format:m output-limit:o quiet:q return:e timing:t"),
    "su": Syntax("flmpP", "csgGw", long="command:c session-command:c fast:f login:l group:g supp-group:G shell:s pty:P"
                 " preserve-environment:p whitelist-environment:w"),
    "runuser": Syntax("flmpP", "csgGwu", long="command:c session-command:c fast:f login:l group:g supp-group:G shell:s"
                      " preserve-environment:p pty:P user:u whitelist-environment:w"),
    "watch": Syntax("bcdegtpxw", "nq", long="beep:b color:c differences:d errexit:e chgexit:g no-title:t precise:p"
                    " exec:x interval:n no-wrap:w equexit:q", in_front=True),
    "parallel": Syntax("0kqrtuXmv", "jnNIadLPSC", in_front=True,
                       long="jobs:j keep-order:k null:0 halt= bar eta progress will-cite joblog= max-args:n"
                       " delimiter:d arg-file:a colsep:C no-run-if-empty:r line-buffer ungroup:u group tag retries="
                       " timeout= delay= verbose:v dry-run results= load= memfree= quote:q max-procs:P"),
}  # fmt: skip


def options(name: str, words: Words) -> Options:
    """Take the *words* of the program *name* apart.

    A word is None if it can be an option that is not known. ``MANY`` stands for any number of words, and behind an
    option the first of them belongs to it.
    """
    syntax = SYNTAX.get(name, Syntax())
    starts_program = syntax.in_front and name not in _READS_ITS_WORDS
    long = {one.partition(":")[0]: one.partition(":")[2] for one in syntax.long.split()}
    letters, listed, certain, mixed, ended = "", name in SYNTAX, True, False, False
    given: list[tuple[str, int, str | None]] = []
    others: list[int] = []
    at = 0
    while at < len(words):
        word = words[at]
        number, at = at, at + 1
        if word is None or ended or len(word) < 2 or word[0] != "-":
            certain = certain and (word not in (None, MANY) or (ended and (word is None or starts_program)))
            others.append(number)
            ended = ended or syntax.in_front
            continue
        if word == "--":
            ended = True
            continue
        mixed = mixed or bool(others)
        found, waiting = _long(word[2:], syntax, long) if word[:2] == "--" else _short(word[1:], syntax)
        letters += "".join(letter for letter, _ in found)
        listed = listed and bool(found) and at + waiting <= len(words)
        given += [(letter, number, text) for letter, text in found if text is not None]
        taken = range(at, min(at + waiting, len(words)))
        given += [(found[-1][0], one, words[one]) for one in taken]
        others += (many := [one for one in taken if words[one] == MANY])
        certain = certain and not many
        at += waiting
    return Options(letters, tuple(given), tuple(others), listed, certain, mixed)


def _short(text: str, syntax: Syntax) -> tuple[list[tuple[str, str | None]], int]:
    """The letters in a word such as ``-ab`` with their texts, and how many of the next words belong to them."""
    found: list[tuple[str, str | None]] = []
    for number, letter in enumerate(text, 1):
        rest = text[number:]
        if letter in syntax.with_word or letter in syntax.with_rest:
            waits = letter in syntax.with_word and not rest
            return [*found, (letter, None if waits else rest)], int(waits)
        if letter not in syntax.flags:
            return [], 0
        found.append((letter, None))
    return found, 0


def _long(text: str, syntax: Syntax, long: Mapping[str, str]) -> tuple[list[tuple[str, str | None]], int]:
    """The same for a word such as ``--name`` or ``--name=text``."""
    name, sign, rest = text.partition("=")
    letter = long.get(name, "")
    if f"{name}==" in long:
        return [("", None)], 2
    if f"{name}=" in long or (letter and letter in syntax.with_word):
        return [(letter, rest if sign else None)], int(not sign)
    if letter and letter in syntax.with_rest:
        return [(letter, rest)], 0
    if text in long:
        return [(letter, None)], 0
    return [], 0
