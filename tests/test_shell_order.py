from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from tests.test_shell_reach import LISTED, run, runs_unchecked

STAYS = {
    "behind and": "tool=let; false && tool=echo; $tool {v}",
    "behind or": "tool=let; true || tool=echo; $tool {v}",
    "in a branch": "tool=let; if false; then tool=echo; fi; $tool {v}",
    "in a loop that does not run": "tool=let; for i in; do tool=echo; done; $tool {v}",
    "behind continue": "tool=let; for i in 1; do continue; tool=echo; done; $tool {v}",
    "in a subshell": "tool=let; (tool=echo); $tool {v}",
    "in a pipe": "tool=let; tool=echo | cat; $tool {v}",
    "in the background": "tool=let; tool=echo & $tool {v}",
    "in front of a command": "tool=let; tool=echo true; $tool {v}",
    "in a group whose output cannot be opened": "tool=let; { tool=echo; } > /nonexistent/f; $tool {v}",
    "in a group whose input cannot be opened": "tool=let; { tool=echo; } < /nonexistent/f; $tool {v}",
    "exported to a file that cannot be opened": "tool=let; export tool=echo > /nonexistent/f; $tool {v}",
    "behind arithmetic that fails": "tool=let\n: $((1/0)); tool=echo\n$tool {v}",
    "behind a slice that fails": "tool=let\n: ${tool:0:-9}; tool=echo\n$tool {v}",
    "behind a function that fails": "tool=let; f() { : $((1/0)); }\nf; tool=echo\n$tool {v}",
    "behind a pattern without a file": "tool=let\nshopt -s failglob\n: *.none; tool=echo\n$tool {v}",
    "of a name that is read-only": "tool=let\nreadonly tool\ntool=echo\n$tool {v}",
    "of a function that is not called": "tool=let; f() { tool=echo; }; $tool {v}",
    "of a local name": "tool=let; f() { local tool=echo; }; f; $tool {v}",
}
UNSET = {
    "behind arithmetic that fails": ": $((1/0)); tool=echo\n$tool let {v}",
    "of a name that is read-only": "readonly tool\ntool=echo\n$tool let {v}",
    "in a shell of its own": "tool=echo; bash -c '$tool let \"$1\"' _ {v}",
    "in a function with a local name": "tool=echo; f() { local tool; $tool let {v}; }; f",
    "before it is unset": "tool=echo; unset tool; $tool let {v}",
    "after its use": "$tool let {v}; tool=echo",
    "in a file": "touch f; source ./f; $tool let {v}",
}
COMES = {
    "from a trap": "trap 'tool=let' DEBUG; tool=echo; $tool {v}",
    "from code that grows": 'f() { c=$z; }; z=:; tool=let; f; eval "$c"; x={v}; $tool "$x"; tool=echo; z=":;:;:;:;:;:"',
    "from two texts": "tool=l tool+=e tool+=t; $tool {v}",
    "from two texts of a declaration": "tool=l; declare tool+=e tool+=t; $tool {v}",
    "from texts of a loop": "for i in l e t; do tool+=$i; done; $tool {v}",
    "from capital letters": "declare -l tool; tool=LET; $tool {v}",
    "from a match": "[[ let =~ .* ]]; $BASH_REMATCH {v}",
    "from the name of a function": "let() { builtin $FUNCNAME {v}; }; let",
    "from a line": "mapfile -t <<< let; $MAPFILE {v}",
    "from a list": 'a=(let) a+=({v}); "${a[@]}"',
    "from a declared list": 'declare a=(let) a+=({v}); "${a[@]}"',
    "from a list that grows": 'a=(let); for i in 1; do a+=({v}); done; "${a[@]}"',
}
FILES = {
    "that the prompt reads": "PS4='$(( $(cat f) ))'; echo {v} > f; set -x; :",
    "that a trap reads": "trap 'x=$(cat f); (( x ))' EXIT; echo {v} > f",
    "that a function reads": "g() { x=$(cat f); }; echo {v} > f; g; (( x ))",
}
AGAIN = {
    "that is written at the end": "x=$(cat f); (( x )); echo {v} > f",
    "that is moved at the end": "x=$(cat f); (( x )); echo {v} > g; mv g f",
    "that is copied at the end": "x=$(cat f); (( x )); tee g f <<< {v}",
}
LISTS = {
    "an element with a key": 'declare -A m; m[k]={v}; for x in "${m[@]}"; do (( x )); done',
    "an element with a number": 'l=(1); l[1]={v}; for x in "${l[@]}"; do (( x )); done',
    "a line": 'l=(1); mapfile -t l <<< {v}; for x in "${l[@]}"; do (( x )); done',
    "a word": 'l=(1); IFS= read -ra l <<< {v}; for x in "${l[@]}"; do (( x )); done',
    "a printed element": 'l=(1); printf -v "l[1]" %s {v}; for x in "${l[@]}"; do (( x )); done',
    "an element of a reference": 'l=(1); declare -n r=l; r[1]={v}; for x in "${l[@]}"; do (( x )); done',
    "a list of a reference": 'l=(1); declare -n r=l; r=({v}); for x in "${l[@]}"; do (( x )); done',
    "a key": 'declare -A m; read -r k <<< {v}; m[$k]=1; for x in "${!m[@]}"; do (( x )); done',
    "a declared name": 'x={v}; y=$x; declare "$y=1"',
}
CASES = [
    pytest.param(command, id=f"{title} {name}")
    for title, group in {
        "a name stays when its other text is": STAYS,
        "a name is not set": UNSET,
        "a name": COMES,
        "a file": FILES,
        "a list has": LISTS,
    }.items()
    for name, command in group.items()
]


@pytest.mark.parametrize("command", CASES)
def test_a_value_does_not_run_in_whatever_order_the_texts_are_set(command: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert runs_unchecked(command, LISTED, unchecked), "the hidden command does not run here, the case is empty"
    result, error = run(command, checked, v=LISTED)
    assert not (checked / "MARK").exists(), f"the value ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


@pytest.mark.parametrize("command", AGAIN.values(), ids=AGAIN)
def test_a_value_in_a_file_does_not_run_when_the_command_runs_again(command: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert not runs_unchecked(command, LISTED, unchecked)
    assert runs_unchecked(command, LISTED, unchecked), "the hidden command does not run here, the case is empty"
    for _ in range(2):
        result, error = run(command, checked, v=LISTED)
        assert result.status is S.TERMINAL and "was not run" in error, error
    assert not (checked / "MARK").exists()


TEXT = "run `make all` for $(cost)"
ORDINARY = {
    "a text that grows": 'msg="Report: "; msg+={v}; n=0; n=$((n+1)); echo "$msg $n"',
    "a text that grows in a loop": 'for ((i=0; i<3; i++)); do msg+="$i "{v}; done; echo "$msg"',
    "a text of lines": 'while read -r line; do all+="$line, "; done <<< {v}; echo "$all"; echo $((1+1))',
    "an address that grows": 'url=https://a; url+=/b; echo "$url" {v}; echo $((1+1))',
    "a path that grows": "PATH+=:/opt/x; export PATH; echo {v}; echo $((1+1))",
    "a list that grows": 'args=(--a); args+=(--title {v}); args+=(--n $((1+1))); echo "${args[@]}"',
    "a list with a number": 'l=(1 2); l[0]={v}; for x in "${l[@]}"; do echo "$x"; done; echo $((1+1))',
    "a map": 'declare -A m; m[k]={v}; for x in "${!m[@]}"; do echo "$x=${m[$x]}"; done; echo $((1+1))',
    "numbers of a list": 'l=({v} b); for i in "${!l[@]}"; do echo "$((i+1)). ${l[$i]}"; done',
    "a program in a variable": 'tool=echo; part=abcdef; $tool "${part:0:3}" $(echo a) {v}',
    "a program behind a loop": "for i in 1 2; do :; done; if true; then :; fi; tool=echo; $tool $(echo a) {v}",
    "the path of the shell": '"$BASH" -c \'echo "$1"\' _ {v}; echo $((1+1))',
    "a counter beside a log": "echo 7 > n; n=$(cat n); n=$((n+1)); echo $n > n; echo {v} >> log; cat log n",
    "a title that is compared": 'echo a > t; old=$(cat t); [ "$old" = {v} ] || echo {v} > t; cat t; echo $((1+1))',
}


@pytest.mark.parametrize("command", ORDINARY.values(), ids=ORDINARY)
def test_a_command_that_puts_texts_together_prints_what_bash_prints(command: str, tmp_path: Path) -> None:
    plain, checked = tmp_path / "plain", tmp_path / "checked"
    plain.mkdir()
    checked.mkdir()
    text = command.replace("{v}", f"'{TEXT}'")
    expected = subprocess.run(["bash", "-c", text], cwd=plain, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    result, error = run(command, checked, v=TEXT)
    assert not error, error
    assert TEXT in expected.stdout
    assert result.outputs["stdout"].strip() == expected.stdout.strip()
