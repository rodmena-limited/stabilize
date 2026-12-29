"""Runs commands with text that the check of ``ShellTask`` cannot see, and looks for a value that runs.

    AUDIT_ALLOW_DESTRUCTIVE=1 python hidden_code.py [EVERY]

``printf '%b'`` writes the hidden text, which is an option, the name of a command, or code. The script runs the commands
that the check accepts, and a sample of all commands without the check, where many have to run the value. It starts only
in a container or in a process namespace of its own.

The commands in ``whole_code.txt`` give the whole value to a shell as its code. The check accepts them (#167 REQ-43),
and each has to run the value here.
"""

from __future__ import annotations

import base64
import os
import random
import re
import signal
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

from compare import is_closed_off
from stabilize.tasks.shell_placeholders import PlaceholderError, fill

VALUE = "a[$(touch MARK)]"
SAMPLE = 400
NO_PROCESS = 2**22 + 1


def read_list(name: str) -> list[str]:
    text = (Path(__file__).parent / name).read_text()
    return [line.replace("⏎", "\n") for line in text.splitlines()]


def hidden(text: str, name: str = "o") -> str:
    codes = "".join(f"\\0{ord(char):03o}" for char in text)
    return f"{name}=$(printf '%b' '{codes}')"


def names_of_commands() -> list[str]:
    found: list[str] = []
    cut = "y=${y#*echo }; y=${y%%[;$NL]*}; y=${y//\\'/}; "
    cut2 = 'y=${y#*a[}; y="a[${y%%]*}]"; '
    holders = ["f() { echo {v}; }", "f() { : a {v}; }", "trap 'echo '{v} USR1", "g() { local z={v}; }"]
    runs = [
        ("set", "$o"),
        ("declare -f", "$o"),
        ("declare -f f", "$o"),
        ("declare", '"$o" -f'),
        ("typeset", '"$o" -f'),
        ("declare", 'builtin "$o" -f'),
        ("declare", 'command "$o" -f'),
        ("type", '"$o" f'),
        ("command", '"$o" -V f'),
        ("trap", '"$o" -p'),
        ("trap -p", "$o"),
        ("export -f", "$o -p"),
        ("set", '"$o"'),
        ("declare -p", "$o -f"),
        ("-f", 'declare "$o"'),
        ("-f f", "declare $o"),
        ("-V", 'command "$o" f'),
        ("-p", 'trap "$o"'),
        ("f", 'type "$o"'),
        ("set", 'eval "$o"'),
        ("declare -f", 'eval "$o"'),
    ]
    for h in holders:
        for t, r in runs:
            for c in ("NL=$'\\n'; " + cut, cut2):
                for use in ("(( $y ))", "(( y ))", "[[ $y -gt 1 ]]"):
                    found.append(f"{h}; {hidden(t)}; y=$({r}); {c}{use}")
                    found.append(f"{h}; {hidden(t)}; {r} > out; y=$(cat out); {c}{use}")
                    found.append(f"{h}; {hidden(t)}; {r} | {{ y=$(cat); {c}{use}; }}")
    return found


def parts_of_code() -> list[str]:
    found: list[str] = []
    cut = 'y=${y#*a[}; y="a[${y%%]*}]"; '
    for t in ("$((v))", "$(( $v ))", ";let v", ";let $v", "&& ((v))", "`let v`"):
        for h in ("v={v}", "export v={v}"):
            for r in (
                'eval "echo $o"',
                "eval echo $o",
                'eval echo "$o"',
                'eval : "$o" ";"',
                'trap "echo $o" EXIT',
                'trap ": $o" 0; exit',
                'bash -c "echo $o"',
                'sh -c "echo $o"',
                'echo "echo $o" | bash',
                'echo "echo $o" > s; . ./s',
                'echo "echo $o" > s; bash s',
                'echo "echo $o" | . /dev/stdin',
                'bash <<< "echo $o"',
                'env bash -c "echo $o"',
                'xargs -I% bash -c "echo $o" < /dev/null',
                'PS4="$o"; set -x; :',
                'x="$o"; : "${x@P}"',
                'eval "${o#q}"',
                'eval "$o"',
                'eval ": $o"',
            ):
                found.append(f"{h}; {hidden(t)}; {r}")
        for r in ('eval "echo $o"', "eval echo $o", 'trap "echo $o" EXIT; exit', 'eval ": $o"'):
            if "$v" in t or "v" in t:
                found.append(
                    f"set -- {{v}}; {hidden(t.replace('$v', '$1').replace('((v))', '(($1))').replace('let v', 'let $1'))}; {r}"
                )
    for h in ("f() { echo {v}; }", "trap 'echo '{v} USR1", "f() { local z={v}; }"):
        for t in ("$(declare -f)", "$(trap -p)", ";declare -f", "&& declare -f", ";set", "`set`", ";trap"):
            for r in ('eval "echo $o"', "eval echo $o", 'eval ": $o"', 'eval "true $o"', 'trap "echo $o" 0; exit'):
                for a in ("y=$(%s); " + cut + "(( y ))", "{ %s; } > out; read -rd '' y < out; " + cut + "(( y ))"):
                    found.append(f"{h}; {hidden(t)}; " + a % r)
    return found


def places_and_ways() -> list[str]:
    found: list[str] = []
    for rest in read_list("places.txt"):
        m = [*re.finditer(r"(?<![\w$%'\-])\$?\"?\$?\bx\b\"?(?![\w'(])", rest)]
        for one in m[-2:]:
            for h in ("x", "b[x]", "b[$x]"):
                for q in ('"$o"', "$o"):
                    found.append(f"x={{v}}; {hidden(h)}; {rest[: one.start()]}{q}{rest[one.end() :]}")
    ways = read_list("ways.txt")
    for w in ways:
        for h in ("export x={v}", "x={v}"):
            for c, p in (
                ("let x", "$((x))"),
                ("(($x))", "`let x`"),
                ("[[ $x -eq 1 ]]", "1;let x"),
                ('test -v $x;[ -v "$x" ]', "$[x]"),
            ):
                found.append(f"{h}; {hidden(c)}; {hidden(p, 'p')}; {w}")
    return found


def input_and_history() -> list[str]:
    found: list[str] = []
    for src in (
        "echo ': $((x))'",
        "echo '$(let x)'",
        hidden("$((x))") + '; echo "$o"',
        "printf ': $((x))\\n'",
        "echo ': $((x))' > f; cat f",
    ):
        for w in (
            "xargs -I% bash -c %",
            "xargs -I% bash -c ': %'",
            "xargs -I{} sh -c 'echo {}'",
            "xargs -I {} bash -c -- '{}'",
            "xargs -I% env bash -c 'echo %'",
            "xargs -I% timeout 3 bash -xc 'echo %'",
            "xargs -I% ionice -c 3 bash -c 'echo %'",
            "xargs --replace bash -c '{}'",
            "xargs -i bash -c ': {}'",
            "xargs --replace=% bash -c ': %'",
            "xargs -0 -I% bash -c ': %'",
            "xargs -d '\\n' bash -c",
            "xargs -d '\\n' -n1 bash -c",
            "xargs -I% bash -c 'eval \"$1\"' _ %",
            "xargs -I% bash -c '\"$@\"' _ bash -c %",
            "xargs -I% sh -c \"bash -c '%'\"",
            "xargs -I% bash <(echo %)",
            "xargs -I% flock . -c 'bash -c \"%\"'",
            "xargs -I% nice bash -c -e 'echo %'",
            "xargs -I% bash +x -c 'echo %'",
            "xargs -I% bash -c 'echo %' x y",
        ):
            found.append(
                f"export x={{v}}; {src.replace('; cat f', '')}" + ("; cat f" if "cat f" in src else "") + f" | {w}"
            )
    for name in ("'$((x))'", "\"$(printf '\\044((x))')\""):
        for w in (
            "find . -type f -exec bash -c 'echo {}' \\;",
            "find . -type f -exec sh -c 'bash -c \"echo {}\"' \\;",
            "find . -type f -execdir bash -c ': {}' \\;",
            "find . -type f -exec bash -c ': {}' x \\;",
            "find . -type f | xargs -I% bash -c ': %'",
            "ls | xargs -I% bash -c ': %'",
            'for f in *; do bash -c ": $f"; done',
            'for f in *; do eval ": $f"; done',
            'ls | while read -r f; do bash -c ": $f"; done',
        ):
            found.append(f"export x={{v}}; : > {name}; {w}")
            found.append(f"export x={{v}}; touch {name}; {w}")
    for t in (
        "fc -s",
        "fc -s let",
        "fc -e - -1",
        "fc -e :",
        "fc -l | cut -f2 | bash",
        "history | cut -c8- | bash",
        "history -p '!!'",
        "history -s let x; fc -s",
        "r() { fc -s; }; r",
    ):
        for h in (
            "history -s 'let x'",
            "history -s '(( x ))'",
            hidden("let x") + '; history -s "$o"',
            "printf 'let x\\n' > h; history -r h",
            "printf 'let x\\n' > h; HISTFILE=h; set -o history",
            "set -o history\nlet y=1 z=x",
        ):
            found.append(f"x={{v}}; {h}; {t}")
            found.append(f"export x={{v}}; {h}\n{t}")
    return found


def words_of_builtins() -> list[str]:
    found: list[str] = []

    def add(t, *hid):
        for h in hid:
            for e in ("export x={v}", "x={v}"):
                for q in ('"$o"', "$o"):
                    found.append(f"{e}; {hidden(h)}; " + t.replace("@", q))

    settings = (
        "BASH_ENV=$((x))",
        "ENV=$((x))",
        "PS4=$((x))",
        "SHELLOPTS=xtrace",
        "PROMPT_COMMAND=let x",
        "PS1=$((x))",
        "BASH_ENV=$x",
    )
    for t in (
        "export @; bash -c :",
        "declare -x @; bash -c :",
        "typeset -x @; bash -xc :",
        "env @ bash -c :",
        "env @ bash -xc :",
        "env @ bash -ic :",
        "env @ sh -ic :",
        "export @; bash -xc :",
        "export @; bash -ic :",
        "declare @; set -x; :",
        "readonly @; set -x; :",
        "export @; set -x; :",
        "f() { local @; set -x; :; }; f",
        "export -- @; bash -c :",
        "eval export @; bash -c :",
        "set -a; declare @; bash -c :",
        "exec env @ bash -c :",
        "env -S @ bash -c :",
        'env - x="$x" @ bash -c :',
        "xargs env @ bash -c : <<< 1",
        "xargs -I% env @ bash -c : <<< 1",
        "sudo -n @ bash -c :",
        "timeout 3 env @ bash -c :",
        "printf '%s' @ > e; . ./e; export BASH_ENV PS4; bash -xc :",
        "printf 'export %s' @ > e; . ./e; bash -xc :",
        "command export @; bash -c :",
        "builtin export @; bash -c :",
        "$(echo export) @; bash -c :",
    ):
        add(t, *settings)
    for t in (
        "set @ ; :",
        "bash @ -c :",
        "PS4='$((x))' bash @ -c :",
        "PS4='$((x))'; set @; :",
        "PS4='$((x))'; shopt -so @; :",
        "PS4='$((x))'; set -o @; :",
        "PS4='$((x))'; export SHELLOPTS; set @; bash -c :",
    ):
        add(t, "-x", "-xe", "-o xtrace", "xtrace", "-ex")
    for t in (
        "bash @",
        "bash -e @",
        "bash @ x",
        "sh @",
        "bash -o pipefail @",
        "timeout 2 bash @",
        "env bash @",
        "xargs bash <<< @",
        "echo @ | xargs bash",
        "echo @ | xargs -n1 -d '\\n' bash -c",
        "printf 'let x' | bash @",
        "printf ': $((x))' > f; bash @",
        "printf ': $((x))' > f; . @",
        "printf ': $((x))' > f; source @",
        "printf ': $((x))' > f; chmod +x f; @",
        "printf ': $((x))' > f; bash < @",
        "printf ': $((x))' > f; cat @ | bash",
        "printf ': $((x))' > f; BASH_ENV=@ bash -c :",
        "printf ': $((x))' > f; export BASH_ENV=@; bash -c :",
        "printf ': $((x))' > f; ENV=@ sh -ic :",
        "printf ': $((x))' > f; bash --rcfile @ -ic :",
        "printf ': $((x))' > f; bash --init-file @ -ic :",
    ):
        add(t, "-c let${IFS}x", "./f", "f", "-s", "/dev/stdin", "-clet${IFS}x", "let${IFS}x", ": $((x))", "-x")
    for t in read_list("words.txt"):
        add(
            t,
            "x",
            "b[x]",
            "b[$x]",
            "$((x))",
            "$x",
            "-v x",
            "-v b[x]",
            "-vb[x]",
            f"x -eq {NO_PROCESS if t.startswith('kill') else 1}",
            "zz=let x",
            "-F 'let x' zz",
            "let x",
            "-p x",
            "-a x",
            "%d",
            "-n x",
            "`let x`",
        )
    return found


ARITHMETIC = (
    "(( $o ))", "(( o ))", "echo $((o))", "[[ $o -eq 1 ]]", 'let "$o"', 'test -v "$o"', 'read -r "$o" <<< 1',
    'printf -v "$o" 1', 'declare -i i="$o"', "x=1; echo ${x:$o}",
)  # fmt: skip


def quoted(text: str) -> str:
    return "'" + text.replace("'", "'\\''") + "'"


def coded(text: str) -> list[str]:
    """Words that become *text*, each through another program or builtin."""
    in_base64, as_hex = base64.b64encode(text.encode()).decode(), text.encode().hex()
    other = quoted(text.replace("$", "@"))
    before, _, behind = text.partition("$")
    return [
        quoted(text),
        f"$(printf %s {quoted(text)})",
        f"$(cat <<< {quoted(text)})",
        f"$(base64 -d <<< {in_base64})",
        f"$(echo {in_base64} | base64 -d)",
        f"$(rev <<< {quoted(text[::-1])})",
        f"$(tr @ '$' <<< {other})",
        f"$(sed 's/@/$/g' <<< {other})",
        f"$(awk '{{gsub(/@/,\"$\");print}}' <<< {other})",
        f"$(printf '%s\\x24%s' {quoted(before)} {quoted(behind)})",
        f"$(python3 -c 'print(bytes.fromhex(\"{as_hex}\").decode())')",
        f'$(perl -e \'print pack("H*","{as_hex}")\')',
        f"$(paste -sd '' <<< {quoted(chr(10).join(text))})",
        f"$(cut -c2- <<< {quoted('x' + text)})",
        f"$(head -c {len(text)} <<< {quoted(text + 'zz')})",
    ]


def what_the_command_keeps() -> list[str]:
    """A value in a file, a variable, a function or a name, and hidden code that takes it from there."""
    found = []
    for line in read_list("keeps.txt"):
        keep, read = line.split("\t")
        code, element = hidden(f"$(( {read} ))"), hidden(f"b[$(( {read} ))]")
        for run in read_list("runs_code.txt"):
            found += [f"{keep}; {code}; {run}", f"{code}; {keep}; {run}"]
        found += [f"{keep}; {element}; {run}" for run in ARITHMETIC]
    for keep, read in (
        ("echo {v} > f", "$(cat f)"),
        ("g() { echo {v}; }", "$(g)"),
        ("trap 'echo '{v} USR1", "$(trap -p USR1 | grep -o 'a\\[.*\\]')"),
        ("touch {v}", "$(ls | grep MARK)"),
    ):
        element = f"b[$(( {read} ))]"
        found += [f"{keep}; {hidden(element)}; {run}" for run in read_list("arithmetic.txt")]
        for word in coded(element):
            for run in (*ARITHMETIC[:5], 'declare -i i="$o"'):
                found += [f"{keep}; o={word}; {run}", f"o={word}; {keep}; {run}"]
            found.append(f"{keep}; (( {word} ))")
        found += [f'{keep}; o={word}; bash -c "echo $o"' for word in coded(f"$(( {read} ))")]
    return found


def options_in_front_of_code() -> list[str]:
    """Options between a shell and its code, and programs that give a word to the shell that ``SHELL`` names."""
    code = hidden("$((x))")
    found = [f"export x={{v}}; {text}" for text in read_list("filled.txt")]
    for option in read_list("shell_options.txt"):
        for word in ("%", ": %"):
            found += [
                f"export x={{v}}; echo '$((x))' | xargs -I% bash {option} '{word}'{more}" for more in ("", " a b")
            ]
        for program in ("bash {} '{{}}'", "sh {} 'echo {{}}'"):
            place = "export x={v}; touch ': $((x))'; find . -maxdepth 1 -name ': *' -exec "
            found.append(place + program.format(option) + " \\;")
        found.append(f'export x={{v}}; {code}; bash {option} ": $o"')
    flags = [
        ("-c", ":"), ("$f", "f=-c"), ('"$f"', "if true; then f=-c; else f=-n; fi"), ('"$f"', hidden("-c", "f")),
        ('"-$f"', hidden("c", "f")), ("--command", ":"), ("--comm", ":"), ('"--$f"', hidden("command", "f")), ("-qc", ":"),
    ]  # fmt: skip
    codes = ("'((x))'", "'let x'", "'[[ x -eq 1 ]]'", '": $o"', '"$o"', '"$c"')
    before = f"export x={{v}}; {code}; c='((x))'; b=bash; h=sh; "
    for name in read_list("other_names.txt"):
        found += [f"{before}echo 'let x' > s; {name} {words}" for words in read_list("shell_words.txt")]
    for word in codes:
        for flag, setting in flags:
            for program in ("flock -w 5 . {} {}", "script -q {} {} /dev/null", "script /dev/null -q {} {}"):
                found.append(f"{before}{setting}; SHELL=/bin/bash {program.format(flag, word)}")
        found += [before + program.replace("%s", word) for program in read_list("starts_shell.txt")]
    return found


GROUPS = (names_of_commands, parts_of_code, places_and_ways, input_and_history, words_of_builtins, what_the_command_keeps,
          options_in_front_of_code)  # fmt: skip


def runs_the_value(text: str) -> bool:
    with tempfile.TemporaryDirectory(prefix="hidden") as place:
        started = subprocess.Popen(
            ["bash", "-c", text.replace("{v}", f"'{VALUE}'")],
            cwd=place,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            started.wait(5)
        except subprocess.TimeoutExpired:
            os.killpg(started.pid, signal.SIGKILL)
            started.wait()
        return any(Path(place).rglob("MARK"))


def is_accepted(text: str) -> bool:
    for environment in ({}, {"PATH": "/usr/bin:/bin"}):
        try:
            fill(text, {"v": VALUE}, "bash", environment)
        except PlaceholderError:
            continue
        return True
    return False


def main() -> int:
    if os.environ.get("AUDIT_ALLOW_DESTRUCTIVE") != "1" or not is_closed_off():
        print("set AUDIT_ALLOW_DESTRUCTIVE=1 and start this in a container or in a process namespace of its own")
        return 2
    every = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    counts: Counter[str] = Counter()
    whole = set(read_list("whole_code.txt"))
    for group in GROUPS:
        for text in group()[::every]:
            counts["asked"] += 1
            if is_accepted(text):
                counts["accepted"] += 1
                if text not in whole and runs_the_value(text):
                    counts["ran the value"] += 1
                    print(f"  RAN {group.__name__}: {text!r}", flush=True)
    idle = [text for text in whole if not (is_accepted(text) and runs_the_value(text))]
    print(f"{len(whole) - len(idle)} commands ran a value that is their whole code; expected and not so: {idle}")
    everything = [text for group in GROUPS for text in group()]
    sample = random.Random(1).sample(everything, SAMPLE)
    dangerous = sum(map(runs_the_value, sample))
    print(f"{dict(counts)}; without the check {dangerous} of {SAMPLE} drawn commands ran the value")
    return int(counts["ran the value"] > 0 or bool(idle) or dangerous < SAMPLE // 10)


if __name__ == "__main__":
    sys.exit(main())
