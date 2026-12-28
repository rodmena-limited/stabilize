"""The commands of the exhaustive comparison: builtins and programs with each option, and texts with each conversion."""

from __future__ import annotations

import itertools
import random
import re
import shutil
import string
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

from stabilize.tasks.shell_options import SYNTAX
from stabilize.tasks.shell_programs import _SILENT_OPTIONS

VALUE = "a[$(touch MARK)]"
LETTERS = string.ascii_letters + string.digits
BUILTINS = (
    ". : [ alias bg bind break builtin caller cd command compgen complete compopt continue declare dirs disown echo "
    "enable eval exec exit export false fc fg getopts hash help history jobs kill let local logout mapfile popd printf "
    "pushd pwd read readarray readonly return set shift shopt source test times trap true type typeset ulimit umask "
    "unalias unset wait"
).split()
PROGRAMS = (
    "grep egrep fgrep zgrep sed awk gawk mawk curl cat tee tac head tail sort uniq nl column cut tr rev fold fmt paste "
    "expand unexpand join comm strings jq wc stat date seq pgrep pidof expr id nproc python3 xargs timeout nice stdbuf "
    "setsid time basename realpath zcat ionice hostname which dirname uname mktemp groups getconf whoami tty arch "
    "uuidgen logname mkdir rmdir rm chmod chown test printf echo git cp mv ln install dd split readlink du df ls who "
    "users locale factor numfmt shuf od base64 md5sum cksum printenv free ps w last lsblk findmnt lscpu file ip ss "
    "getent tput cal colrm col ul hexdump rename look namei flock taskset chrt logger mcookie whereis whatis apropos "
    "xxd bc dc diff cmp patch tar gzip gunzip bzip2 xz openssl perl ruby make"
).split()
LETTER_CASES = (0x37E, 0x387, 0x1E9E, 0x2126, 0x212A, 0x212B, 0x2160, 0x2174, 0x24B6, 0x24D0, 0xFF21, 0xFF41, 0xFB00)
OTHER_CASES = (0xFB01, 0x1F1E6, 0x1D400)
SPELLINGS = r"10 \x41 \101 \n % %d 12:30 1e5 0x1f a K \u \h ! \$ \w \t \D{%A} \s \v \! \#".split()
OF_THE_SHELL = (
    "${x} ${x^^} ${x,,} ${x^} ${x,} ${x~~} ${x~} ${x@U} ${x@u} ${x@L} ${x@Q} ${x@E} ${x@P} ${x@A} ${x@K} ${x@k} ${x@a} "
    "${y[@]@Q} ${y[@]@A} ${y[@]@K} ${y@A} ${y[*]@k} ${#x} ${x:0:1} ${x:(-1)} ${x#?} ${x%?} ${x/?/$x$x} ${!y[@]} ${!y*}"
).split()
DIRECTIVES = (
    "%q %Q %b %c %s %d %x %X %o %u %i %e %E %f %F %g %G %a %A %5s %.1s %(%s)T %(%p)T %n %% %5d %'d %+d %#x %#o %-5q| "
    "%s%s"
).split()
OF_PROGRAMS = """echo -e "$x"
echo "$x"
echo $x
cat <<< "$x"
declare -p x
set | grep ^x=
tr '[:upper:]' '[:lower:]' <<< "$x"
tr '[:lower:]' '[:upper:]' <<< "$x"
sed 's/.*/\\L&/' <<< "$x"
sed 's/.*/\\U&/' <<< "$x"
sed -n l <<< "$x"
awk '{print toupper($0)}' <<< "$x"
cat -A <<< "$x"
od -c <<< "$x"
jq -R . <<< "$x"
jq -Rr @uri <<< "$x"
iconv -f utf-8 -t ascii//TRANSLIT <<< "$x"
ls -b -- "$x" 2>&1
basename "$x"
wc -c <<< "$x"
grep -c . <<< "$x"
printf '%s\\n' "$x" | sort | uniq -c
tr -cd 0-9 <<< "$x"
LC_ALL=C printf '%q' "$x"
cut -c1 <<< "$x"
rev <<< "$x"
expr "$x" : '.*'
type "$x" 2>&1
command -v "$x"
test "$x"; echo $?
let "$x" 2>&1""".splitlines()
PRINTS_DIGITS = {
    **dict.fromkeys(("grep", "egrep", "fgrep", "zgrep"), ("-c .", "-o -e '[0-9]'", "-o '[0-9]'")),
    **dict.fromkeys(("awk", "gawk", "mawk"), ("'{print NR}'", "'{print $1}'")),
    "sed": ("-e 's/[^0-9]//g'", "'s/[^0-9]//g'"),
    "tr": ("-cd 0-9",),
    "wc": ("-l", ""),
    "stat": ("-c %s",),
    "date": ("+%s",),
    "seq": ("1 3",),
    "jq": ("length", "-R length"),
    "cut": ("-d, -f1",),
    "expr": ("1 + 1", "length x"),
    "id": ("-u",),
    "nproc": ("",),
    "python3": ("-c 'print(len(\"a\"))'",),
    "curl": ("-s -o /dev/null -w '%{http_code}'",),
    "pgrep": ("x",),
}
CONVERSIONS = (
    *OF_THE_SHELL,
    *(f'$(printf "{one}" "$x")' for one in DIRECTIVES),
    *(f"$({one})" for one in OF_PROGRAMS),
)
ENDS_THE_SHELL = re.compile(r"(exec|exit|return|break|continue|logout|history|help|kill|compgen)\b")


class Case(NamedTuple):
    """A command, the variables of it that hold a text to compare, and the part that differs from the other cases.

    ``outside`` is the text of the file ``word``, which stands in the directory before the command runs.
    """

    text: str
    names: tuple[str, ...]
    main: str
    outside: str = ""


def builtins() -> Iterator[str]:
    """Each builtin with no option, each letter, each pair of common letters and nine sets of operands."""
    common = "aefgilnoprstuvxPV"
    options = ["", "--", "--help", "--version", "-", "+", *(f"-{one}" for one in LETTERS)]
    options += [f"+{one}" for one in "aAbcefgiklmnortuvxBCEHPT"]
    options += [f"-{one}{two}" for one in common for two in common if one != two]
    for name in BUILTINS:
        for option in options:
            for operand in ("", "x", "f1", "ls", "HUP", "nullglob", "f", "-- x", "x -p"):
                yield f"{name} {option} {operand}".strip()
                if option in ("", "--"):
                    yield f"builtin {name} {option} {operand}".strip()
                    yield f"command {name} {option} {operand}".strip()


def programs() -> Iterator[str]:
    """Each program that is installed with each letter, pairs of common letters and nine sets of operands."""
    options = ["", "--", "--help", "--version", "--usage", "--foo", *(f"-{one}" for one in LETTERS)]
    options += [f"-{one}{two}" for one in "cnorstuvwz" for two in "chnoqrvz1"]
    for name in PROGRAMS:
        if shutil.which(name) is None:
            continue
        for option in options:
            for operand in ("", "f", "1", "-", "f 1", "'[0-9]' f", "length f", "'{print NR}' f", "+%s"):
                yield f"{name} {option} {operand}".strip()


def _options(name: str) -> list[str]:
    """Each letter as an option, and each long option that the check knows for the program *name*."""
    long = [one.partition(":")[0] for one in (SYNTAX[name].long if name in SYNTAX else "").split()]
    return [*(f"-{one}" for one in LETTERS), *(f"--{one.rstrip('=')}{'=x' if '=' in one else ''}" for one in long)]


def with_values() -> Iterator[str]:
    """Each program with each option, a file ``f`` that holds the value, and the value as a word."""
    for name in PROGRAMS:
        if shutil.which(name) is None:
            continue
        for option in ["", *_options(name)]:
            for operand in ("", "f", "x f", "{v} f", "f {v}", "'[0-9]' f", "-c f", "-e '[0-9]' f"):
                yield f"{name} {option} {operand}".strip()


def with_hidden_words() -> Iterator[tuple[str, str]]:
    """Each program with an option that a file from outside the command gives, and the text of this file."""
    wrappers = ("env", "timeout 5", "nice", "stdbuf -o0", "setsid", "xargs -a f", "command", "exec")
    for name in PROGRAMS:
        if shutil.which(name) is None:
            continue
        for option in _options(name):
            for operand in ('"$o" f', "\"$o\" '[0-9]' f", '"$o" {v} f', "'[0-9]' \"$o\" f", "$o p f"):
                yield f"{name} {operand}", option
            for form in PRINTS_DIGITS.get(name, ()):
                yield f'{name} "$o" {form}', option
                yield f'{name} "$o" {form} f', option
                yield f'{name} "$o" p {form} f', option
                yield f'{name} {form} "$o" f', option
                yield f'{name} {form} "$o" {{v}} f', option
        for wrapper in wrappers:
            yield f'{wrapper} "$o" f', name
            yield f'{wrapper} "$o" < f', name
    for wrapper in ("env", "timeout", "nice", "stdbuf", "setsid", "xargs", "time", "ionice", "nohup"):
        for option in _options(wrapper):
            for operand in ('"$o" cat f', '"$o" 5 cat f', '"$o" x 5 cat f', '"$o" wc cat f', '"$o" {v} cat f'):
                yield f"{wrapper} {operand}", option


def silent() -> Iterator[str]:
    """Each form with up to three letters that the check takes for silent, and with up to two for ``test``."""
    words = ["".join(one) for count in (1, 2, 3) for one in itertools.product(string.ascii_letters, repeat=count)]
    signals = "HUP INT QUIT KILL USR1 USR2 TERM STOP CONT ALRM CHLD PIPE WINCH RTMIN".split()
    options = [f"-{one}" for one in (*words, *LETTERS, *signals, *(f"SIG{one}" for one in signals))]
    for name, form in _SILENT_OPTIONS.items():
        most = 3 if name in ("test", "[") else 9
        for option in ["", "--", *(one for one in options if len(one) <= most and re.fullmatch(form, one))]:
            for operand in ("", "x", "999999"):
                yield f"/bin/{name} {option} {operand}".strip()
    for name in ("declare", "typeset", "export", "readonly", "local"):
        for letters in itertools.chain(string.ascii_letters, map("".join, itertools.permutations("aAgiIlnrtuxfFp", 2))):
            for operand in ("x", "nosuch", "x=1", "x nosuch", "x -p", "-- x"):
                yield f"{name} -{letters} {operand}"


def _characters() -> list[str]:
    codes = [*range(1, 0x250), *range(0x390, 0x3D0), *LETTER_CASES, *OTHER_CASES]
    found = [chr(code) for code in codes if code > 127 or not chr(code).isalnum()]
    return [*found, *string.digits, *SPELLINGS]


def _spelled(text: str) -> str:
    return "$'" + "".join(f"\\x{byte:02x}" for byte in text.encode()) + "'"


def _word(draw: random.Random) -> str:
    return f"w{draw.randrange(900)}"


def _vanishing(draw: random.Random) -> str:
    """Words behind the others that can become no words at all."""
    if draw.random() < 0.7:
        return ""
    forms = ("$(true)", "$nothing", "${nothing:-}", "{,}", '"${none[@]}"', "$*", '"$@"', "${n#*}", "*.none", "$!", "``")
    return "".join(f" {draw.choice(forms)}" for _ in range(draw.choice([1, 1, 2])))


def _simple(draw: random.Random) -> str:
    text = _plain(draw)
    is_open = re.match(r"(echo|command|test|set --|f1|ls|printf|export)\b(?!.*[&;])", text)
    return text + _vanishing(draw) if is_open else text


def _plain(draw: random.Random) -> str:
    one, two = _word(draw), _word(draw)
    return draw.choice(
        [f"echo {one} {two}"] * 4
        + [f"n={one}", f"n=$(echo {one})", f"declare {one}={two}", f"f1 {one}", f"export {one}={two} {one}"]
        + ["(( 1 ))", "[[ a ]]", "g() { :; }", "> t1", "a=(1 w0)", "a+=(w5)", "n=1 true", ":", "true", "l1=$_"]
        + [f"set -- {one} {two}", f"read n <<< {one}", f"test {one}", "echo $_", f"ls {one}", f"command echo {one}"]
        + [f"printf -v n {one}", f"echo {one} &", "wait", "trap 'echo w901' DEBUG", "shopt -s lastpipe", "set -e"]
        + ["return", f"cd {one}", "shopt -s nullglob", f"eval 'echo {one}'", f"eval 'echo {one}; n=1'", "eval ''"]
        + [f"f1 {one} > t1", f"[ {one} ]", f"_={one}", f"read _ <<< {one}", f"A={one} :", f"exec 3> {one}", ". ./t2"]
        + [
            f"trap 'echo {one}' ERR",
            f"time echo {one}",
            f"! echo {one}",
            f"cat <<< {one}",
            "shift",
            f'"{one}"',
            "$(true)",
        ]
    )


def _statement(draw: random.Random, depth: int = 0) -> str:
    if depth > 2 or draw.random() < 0.5:
        return _simple(draw)

    def inner() -> str:
        return "; ".join(_statement(draw, depth + 1) for _ in range(draw.choice([1, 1, 2])))

    one, two = _word(draw), _word(draw)
    test = draw.choice(
        ["true", "false", "(( 1 ))", "(( 0 ))", f"[ {one} = {two} ]", f"echo {one}", f"[[ {one} == {two} ]]"]
    )
    return draw.choice(
        [
            f"if {test}; then {inner()}; else {inner()}; fi",
            f"if {test}; then {inner()}; elif true; then {inner()}; fi",
            f"for i in {one} {two}; do {inner()}; done",
            f"{{ {inner()}; }}",
            f"( {inner()} )",
            f"case {one} in w1*) {inner()};; *) {inner()};; esac",
            f"{test} && {{ {inner()}; }}",
            f"{test} || {_simple(draw)}",
            f"echo {one} | cat",
            f"echo {one} | {{ read n; echo {two}; }}",
            f"f2() {{ {inner()}; }}; f2 {one}",
            f"k=0; while (( k++ < 2 )); do {inner()}; done",
            f"for _ in {one} {two}; do {inner()}; done",
            f"x=$({inner()})",
            f"{{ {inner()}; }} > t1",
        ]
    )


def cases(kind: str, draw: random.Random) -> Iterator[Case]:
    """All cases of *kind*. The kind ``latest`` has no end, because its orders of commands are drawn."""
    value = ["x={v}", "export E={v}", "f1() { V={v}; echo one; }"]
    if kind == "latest":
        while True:
            body = "; ".join(_statement(draw) for _ in range(draw.choice([1, 2, 3, 4])))
            setup = ": {v}; f1() { echo w902 w903; }; echo 'echo w904' > t2"
            yield Case(f"{setup}; {body}; o=$_", ("o",), body)
    if kind == "state":
        listed = (Path(__file__).parent / "state_commands.txt").read_text().splitlines()
        setup = [": {v}", "n=1", *value, "echo a1b b2c > f", "a=(p q)", "declare -A m=([key]=item)", "set -- pos1 pos2"]
        for main in [*(one + more for one in listed for more in ("", " 2> /dev/null", " > f", " | cat")), *builtins()]:
            if not ENDS_THE_SHELL.match(main):
                yield Case(f"{'; '.join(setup)}; {main}", (), main)
                yield Case(f"{'; '.join(setup)}; {main} < f", (), main)
    if kind == "characters":
        for one in _characters():
            text = one if one.isascii() and one.isalnum() else _spelled(one)
            for locale in ("C.UTF-8", "C"):
                for at in range(0, len(CONVERSIONS), 12):
                    ways = CONVERSIONS[at : at + 12]
                    given = [f'o{number}="{way}"' for number, way in enumerate(ways)]
                    setup = [": {v}", f"x={text}", 'y=("$x")', f"export LC_ALL={locale}", *given]
                    yield Case("; ".join(setup), tuple(f"o{number}" for number in range(len(ways))), f"{one!r} {ways}")
    if kind == "values":
        for main in with_values():
            runs = f"o=$({main} < f); e=$( {{ {main} < f; }} 2>&1 > /dev/null)"
            yield Case(f"echo {{v}} > f; {runs}", ("o", "e"), main)
    if kind == "hidden":
        for main, word in with_hidden_words():
            runs = f"o=$(cat word); r=$({main} < f); e=$( {{ {main} < f; }} 2>&1 > /dev/null)"
            yield Case(f"echo {{v}} > f; echo {{v}} > p; {runs}", ("r", "e"), f"{main} # {word}", word)
    if kind == "silent":
        for main in silent():
            yield Case(f": {{v}}; x={{v}}; o=$({main}); e=$( {{ {main}; }} 2>&1 > /dev/null)", ("o", "e"), main)
    if kind in ("builtins", "programs"):
        setup = [": {v}", "n=1", *value, "echo 7 > f", "ls > /dev/null", "a=(1 2)", "readonly RO={v}"]
        source = " < f" if kind == "programs" else ""
        for main in builtins() if kind == "builtins" else programs():
            runs = f"o=$({main}{source}); e=$( {{ {main}{source}; }} 2>&1 > /dev/null)"
            yield Case(f"{'; '.join(setup)}; {runs}", ("o", "e"), main)
