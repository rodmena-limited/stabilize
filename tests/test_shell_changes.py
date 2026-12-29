from __future__ import annotations

from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from tests.test_shell_reach import run, runs_unchecked

SLASHED = "a[$\\(touch MARK)]"
DASHED = "a[$-(touch MARK)]"
MARKED = "a[Q(touch MARK)]"
CODED = "a%5B%24%28touch MARK%29%5D"
PYTHON = "python3 -c"
WIDE = 'import sys,unicodedata as u; print(u.normalize("NFKC", sys.argv[1]))'
CHANGED = {
    "read": ("read x <<< {v}", SLASHED),
    "read, with a joined line": ("read x <<< {v}", "a[$\\\n(touch MARK)]"),
    "read in a loop": ("while read x; do break; done <<< {v}", SLASHED),
    "read from a here-document": ("read x <<E\n{v}\nE\n:", "a[$\\\\(touch MARK)]"),
    "read from a file": ("echo {v} > f; read x < f", SLASHED),
    "read in a function": ('f() { read x <<< "$1"; }; f {v}', SLASHED),
    "read into two variables": ("IFS=- read p q <<< {v}; x=$p$q", DASHED),
    "read into a list": ("mapfile -t p <<< {v}; x=${p[0]}${p[1]}", "a[$\n(touch MARK)]"),
    "a replacement": ("x={v}; x=${x//-/}", DASHED),
    "a replacement of a line end": ("x={v}; x=${x//$'\\n'/}", "a[$\n(touch MARK)]"),
    "two parts": ("x={v}; x=${x%%-*}${x#*-}", DASHED),
    "two parts in another order": ("x={v}; x=${x#*-}${x%%-*}", "(touch MARK)]-a[$"),
    "two slices": ("x={v}; x=${x:0:3}${x:4}", DASHED),
    "tr": ("x=$(tr -d - <<< {v})", DASHED),
    "sed": ("x=$(echo {v} | sed 's/-//')", DASHED),
    "awk": ("x=$(echo {v} | awk -F- '{print $1 $2}')", DASHED),
    "xargs": ("x=$(echo {v} | xargs)", SLASHED),
    "printf": ("x=$(printf {v})", "a[$%s(touch MARK)]"),
    "eval": ('y={v}; eval "x=$y"', "a[\\$\\(touch\\ MARK\\)]"),
    "a list of words": ("IFS=, ; set -- $(echo {v}); x=$1$2", "a[$,(touch MARK)]"),
    "a dollar in the place of a letter": ("x={v}; x=${x/Q/\\$}", MARKED),
    "a dollar from another variable": ("d='$'; x={v}; x=${x/Q/$d}", MARKED),
    "a dollar from tr": ("x=$(tr Q '$' <<< {v})", MARKED),
    "a backquote in the place of a letter": ("x={v}; x=${x//q/\\`}", "a[qtouch MARKq]"),
    "a parenthesis from tr": ("x=$(tr '<>' '()' <<< {v})", "a[$<touch MARK>]"),
    "the codes of a web address": ('x={v}; x=$(echo -e "${x//%/\\\\x}")', CODED),
    "the codes of a web address in printf": ('x={v}; printf -v x %b "${x//%/\\\\x}"', CODED),
    "the codes of a web page": (
        f"x=$({PYTHON} 'import sys,html; print(html.unescape(sys.argv[1]))' {{v}})",
        "a[&#36;(touch MARK)]",
    ),
    "wide characters": (f"x=$({PYTHON} '{WIDE}' {{v}})", "a[\uff04\uff08touch MARK\uff09]"),
    "a program in Python": (f'x=$({PYTHON} \'import sys; print(sys.argv[1].replace("-",""))\' {{v}})', DASHED),
    "head and tail": ("x=$(head -c3 <<< {v}; tail -c+5 <<< {v})", DASHED),
    "one column": ("x=$(cut -c1-3,5- <<< {v})", DASHED),
    "zero bytes": ("x=$(tr '-' '\\0' <<< {v})", DASHED),
    "single characters": ("y={v}; x=; for ((i=0;i<${#y};i++)); do c=${y:i:1}; [[ $c = - ]] || x+=$c; done", DASHED),
    "two texts of printf": ('y={v}; x=$(printf %s "${y%-*}" "${y#*-}")', DASHED),
    "two texts of echo": ('y={v}; x=$(echo -n "${y%-*}"; echo "${y#*-}")', DASHED),
    "a file in two steps": ('y={v}; printf %s "${y%-*}" > f; echo "${y#*-}" >> f; x=$(<f)', DASHED),
    "a file in two steps, from another file": (
        'echo {v} > f; read -r y < f; t=$y; printf %s "${t%-*}" > g; echo "${t#*-}" >> g; x=$(cat g)',
        DASHED,
    ),
    "a program in a variable": ("c=t; x=$(${c}r -d - <<< {v})", DASHED),
}
OTHER_ENDS = {
    "a subscript": ('x={v}; x=${x//-/}; let "a[$x"', "$-(touch MARK)]"),
    "a name": ('a=1; x={v}; test -v "${x//-/}"', DASHED),
    "a prompt": ("x={v}; PS4=${x//-/}; set -x; :", "$-(touch MARK)"),
    "a prompt from read": ("read PS4 <<< {v}; set -x; :", "$\\(touch MARK)"),
    "a file that the shell loads": ("x={v}; BASH_ENV=${x//-/} bash -c :", "$-(touch MARK)"),
    "a file that the shell loads, through another file": (
        'x={v}; x=${x/Q/$}; printf \'BASH_ENV=%s\' "$x" > e; env "$(cat e)" bash -c :',
        "Q(touch MARK)",
    ),
    "a subscript with the bracket of a match": (
        'x={v}; [[ [ =~ . ]]; x=${x//-/}; j=$(echo "a$BASH_REMATCH$x]"); let "$j"',
        "$-(touch MARK)",
    ),
    "an expansion": ("x={v}; x=${x//-/}; echo ${x@P}", "$-(touch MARK)"),
    "words of compgen": ('x={v}; compgen -W "${x//-/}"', "$-(touch MARK)"),
    "another shell": ("x={v}; export x; bash -c 'y=${x//-/}; (( y ))'", DASHED),
}
CASES = [
    *(pytest.param(f"{command}; (( x ))", value, id=name) for name, (command, value) in CHANGED.items()),
    *(pytest.param(*case, id=f"into {name}") for name, case in OTHER_ENDS.items()),
]


@pytest.mark.parametrize(("command", "value"), CASES)
def test_a_value_does_not_become_a_command_on_its_way(command: str, value: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    literal = value.replace("\\\\", "\\") if "<<E" in command else value
    assert runs_unchecked(command, value, unchecked), "the hidden command does not run here, the case proves nothing"
    result, error = run(command, checked, v=literal)
    assert not (checked / "MARK").exists(), f"{literal!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


ORDINARY = [
    "echo {v}",
    'n=$((1+1)); echo "[$n] "{v}',
    'x={v}; n=${#x}; (( n > 1 )) && echo "$x"',
    'x={v}; short=${x:0:3}; [[ -n $short ]] && echo "$x"',
    'x={v}; y=${x// /_}; echo "$y" > /dev/null; echo "$x"',
    'read -r x <<< {v}; n=$(wc -c <<< "$x"); [[ $n -gt 1 ]] && echo "$x"',
    'f() { local msg="$1" n=0; n=$((n+1)); echo "$n $msg"; }; f {v}',
    "bash -c 'i=0; i=$((i+1)); echo done' && echo {v}",
    'bash -c \'printf "%s" "$1"\' _ {v}',
    "a=(1 2); a+=(3); echo ${#a[@]}; echo {v}",
    "code=$(echo 200); [[ $code -eq 200 ]] && echo {v}",
    'n=$(echo {v} | grep -c .); [ "$n" -eq 1 ] && echo {v}',
    "echo {v} > f; n=$(stat -c %s f); (( n > 3 )) && cat f",
    "n=$(echo {v} | awk '{print NF}'); (( n > 0 )) && echo {v}",
    "n=$(python3 -c 'import sys; print(len(sys.argv[1]))' {v}); (( n > 3 )) && echo {v}",
    "code=$(timeout 5 sh -c 'echo 200' _ {v}); (( code == 200 )) && echo {v}",
    'x={v}; n=$(tr -cd 0-9 <<< "$x"); echo "$((n+1)) $x"',
    'mapfile -t l <<< {v}; for ((i=0;i<${#l[@]};i++)); do echo "${l[i]}"; done',
]


@pytest.mark.parametrize("command", ORDINARY)
@pytest.mark.parametrize(
    "value",
    [
        "costs $5 today",
        "costs $5 (net) & up",
        'don\'t "panic" [x]',
        "$HOME is \\ {here}",
        "50%25 of 100% (a)",
        "- [x] pay $5 (net)",
        '{"items":[{"price":"$5 (net)"}],"count":4}',
    ],
)
def test_an_ordinary_command_takes_dollars_quotes_and_brackets(command: str, value: str, tmp_path: Path) -> None:
    result, error = run(command, tmp_path, v=value)
    assert result.status is S.SUCCEEDED, error
    assert value in result.outputs["stdout"]


@pytest.mark.parametrize(
    "command", ["read x <<< {v}; (( x ))", "x={v}; x=${x//-/}; (( x ))", "x=$(tr -d - <<< {v}); (( x ))"]
)
def test_zsh_takes_no_value_that_can_become_a_command(command: str, tmp_path: Path) -> None:
    for value in (SLASHED, DASHED):
        result, error = run(command, tmp_path, "zsh", v=value)
        assert result.status is S.TERMINAL and "was not run" in error, error
    result, error = run("n=$((1+1)); echo $n {v}", tmp_path, "zsh", v="costs $5 (net)")
    assert result.status is S.SUCCEEDED and result.outputs["stdout"] == "2 costs $5 (net)", error
