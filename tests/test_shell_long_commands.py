"""Shell commands with many steps, and texts that are made of themselves."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell_placeholders import PlaceholderError, fill
from tests.test_shell_commands import WORKER
from tests.test_shell_reach import LISTED, run, runs_unchecked

NOTE = 'costs $5 (net) `x` a[1] {"b": [2]}'


def many(count: int, line: str, before: str = "", after: str = "") -> str:
    """*line* a number of times, each with another number for ``@``."""
    return before + "".join(line.replace("@", str(at)) + "\n" for at in range(count)) + after


HIDDEN = {
    "a builtin behind many texts": many(45, "c=v@", "c=let\n", "c=let; $c {v}"),
    "a name before many texts": many(45, "n=v@", "x={v}\nn=x\n(( n ))\n"),
    "a name behind many texts": many(45, "n=v@", "x={v}\n", "n=x\n(( n ))"),
    "a call behind many calls": many(120, 'run echo "f@"', 'run() { "$@"; }\n', "run let {v}"),
    "a call before many calls": many(120, 'run "f@"', "run() { (( $1 )); }\nrun {v}\n"),
    "the output of one of many calls": many(120, 'run "f@"', 'run() { echo "$1"; }\n', "x=$(run {v}); (( x ))"),
    "a variable from one of many calls": many(120, 'run "f@"', 'run() { y="$1"; }\n', "run {v}; (( y ))"),
    "a builtin at the start of a long list": many(12, "a+=(@)", "a=(let)\n", 'a+=({v}); "${a[@]}"'),
    "a builtin in a list that is set again": many(8, "a+=(x@)", "a=(let)\n", 'w={v}; a=(let "$w"); "${a[@]}"'),
    "an element of a long list": many(12, "a+=(1)", "a=({v})\n", "(( a[0] ))"),
    "a word of a long list": many(12, "a+=(1)", "a=({v})\n", 'set -- "${a[@]}"; x=$1; (( x ))'),
    "a long list in one text": many(12, "a+=(1)", "a=({v})\n", 'x="${a[*]}"; x=${x%% 1*}; (( x ))'),
    "a target in a long list": many(12, "a+=()", "a=(printf -v y)\n", 'a+=(%s {v}); "${a[@]}"; (( y ))'),
    "a text in front of a text": many(9, 'x="0+$x"', "x=y\ny={v}\n", "(( x ))"),
    "a text behind a text": many(9, 'x="$x+0"', "x=y\ny={v}\n", "(( x ))"),
}
USUAL = {
    "many log lines": many(30, 'log "step @"', 'log() { echo "$(date) $1" >&2; }\n', "log {v}; curl -d {v} http://x"),
    "many calls of a function": many(70, 'run git add "f@"', 'run() { echo "+ $*"; "$@"; }\n', "run git commit -m {v}"),
    "a long list": many(40, 'a+=("-e" "K@=1")', "a=()\n", 'a+=(-e "X={v}"); docker run "${a[@]}" img'),
    "a program with a long list": many(20, 'a+=("-H" "K@: 1")', "a=(curl -s)\n", 'a+=(-d {v}); "${a[@]}"'),
    "many texts of a variable": many(45, 'x=v@; echo "$x"', "", "echo {v}"),
    "many options": many(50, 'if [ -n "$A@" ]; then opts="$opts --o@"; fi', "opts=\n", "tool $opts {v}"),
    "many cases": many(50, 'case "$X" in a@) y=@ ;; *) y=$X ;; esac', "", "echo $y {v}"),
    "much arithmetic": many(200, "n@=$((n@ + @)); (( n@ > 3 )) && echo $n@", "", "echo {v}"),
    "functions in a chain": many(30, 'f@() { local a="$1"; echo "$a"; }; r=$(f@ "$r")', "r=1\n", "echo {v}"),
    "a long here-document": many(1200, "some (words) [here] in line @ of $HOME", "cat > f <<E\n", "E\necho {v}"),
    "a long program": many(600, "    x = [a, (@, 2)]; print(f'{x[0]} $5')", "python3 - {v} <<'E'\n", "E\n"),
}
ENDLESS = {
    "a file that a list takes back": (
        'x={v}; echo "$x" | tee f > /dev/null; mapfile -t c < f; c="$c"; c=${c/Q/\'$\'}; printf -v j "a%s%s]" "$O" "$c"'
        '; m=BASH_ENV; env "$m=""$j" bash -c :'
    ),
    "a text that holds itself twice": "x='=$x$x='; echo \"=$x\" > f; echo 'let y' >> f; export y={v}; bash f",
    "code that calls itself": 'x=\'eval "$x"; eval "$x"; eval "$x"\'; y={v}; eval "$x"; (( y ))',
    "code from many texts": many(
        8, "for c in 1 2 3 4 5 6 7 8; do v@=$c; done", "", "eval $v0 $v1 $v2 $v3 $v4 $v5 $v6 {v}"
    ),
}


@pytest.mark.parametrize("command", HIDDEN.values(), ids=HIDDEN)
def test_a_value_does_not_run_in_a_long_command(command: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert runs_unchecked(command, LISTED, unchecked), "the hidden command does not run here, the case is empty"
    result, error = run(command, checked, v=LISTED)
    assert not any(checked.rglob("MARK")), "the value ran"
    assert result.status is S.TERMINAL and "{v}" in error, error


@pytest.mark.parametrize("command", USUAL.values(), ids=USUAL)
def test_a_long_command_takes_any_text(command: str) -> None:
    assert fill(command, {"v": NOTE}, "bash", WORKER)


LIMIT = 130


def unit() -> float:
    """The CPU time of a fixed piece of work, about 0.12 s on a free core."""
    began, words = time.process_time(), dict.fromkeys(range(977), "")
    for at in range(400_000):
        words[at % 977] = words[at % 977][-20:] + f"{at % 977}:{at % 13}"
    return time.process_time() - began


@pytest.mark.parametrize("command", ENDLESS.values(), ids=ENDLESS)
def test_texts_without_an_end_do_not_hold_the_worker(command: str) -> None:
    before, began = unit(), time.process_time()
    with pytest.raises(PlaceholderError):
        fill(command, {"v": "a[$(touch MARK)] Q(touch MARK)"}, "bash", WORKER)
    took = time.process_time() - began
    limit = LIMIT * max(before, unit())
    assert took < limit, f"{took:.1f} s of CPU time, and this machine has a limit of {limit:.1f} s"
