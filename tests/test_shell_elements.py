from __future__ import annotations

from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from tests.test_shell_reach import BARE, LISTED, TEXT, run, runs_unchecked

HELD = 'x={v}; k="b[$x]"; a=1; '
ELEMENTS = {
    "read": "read 'a[k]' <<< 1",
    "read, in double quotes": 'read "a[k]" <<< 1',
    "read, without quotes": "read a[k] <<< 1",
    "read, with backslashes": "read a\\[k\\] <<< 1",
    "read, with an escape": "read $'a\\x5bk]' <<< 1",
    "read, in pieces": "read a'['k']' <<< 1",
    "read, behind a prompt": "read -p 'go [y/n]' 'a[k]' <<< 1",
    "read, in a function": 'f() { local i=k; read "a[$1]" "b[i]" <<< "1 2"; }; f 0',
    "read, by another name": "c=read; $c 'a[k]' <<< 1",
    "read, by a name in a variable": "n='a[k]'; c=read; $c $n <<< 1",
    "unset": "unset 'a[k]'",
    "unset, with a calculation": "unset 'a[k + 1]'",
    "unset, with a calculation in double quotes": 'unset "a[1 + k]"',
    "unset, with a comparison in double quotes": 'unset "a[1 == k]"',
    "unset, by the name of the subscript": 'n=k; unset "a[$n]"',
    "unset, by the subscript in a variable": "n='[k]'; unset \"a$n\"",
    "unset, in a loop": "for n in 'a[k]'; do unset \"$n\"; done",
    "declare": "declare 'a[k]=1'",
    "declare, without quotes": "declare a[k]=1",
    "declare, with quotes around the name": "declare 'a[k]'=1",
    "declare, with an assignment inside": "declare 'a[j=k]=1'",
    "declare, behind another element": "declare 'z[0]=1 2' 'a[k]=1'",
    "local": "f() { local 'a[k]=1'; }; f",
    "a reference": "declare -n r='a[k]'; r=1",
    "code": "eval 'a[k]=1'",
    "code, with quotes around the name": "eval 'a[k]'=1",
    "code, by a name in a variable": "n='a[k]'; eval \"$n=1\"",
    "code of another shell": "export k; bash -c 'a[k]=1'",
    "code that reads": "eval 'read \"a[k]\" <<< 1'",
    "code of a trap": "trap 'a[k]=1' EXIT",
}
STORED = {
    "read": "read 'y[0]' <<< \"a[$x]\"",
    "read, without quotes": 'read y[0] <<< "a[$x]"',
    "read, by a name in a variable": 'n=\'y[0]\'; read "$n" <<< "a[$x]"',
    "printf": 'printf -v "y[0]" %s "a[$x]"',
    "declare": 'declare "y[0]=a[$x]"',
    "declare, with quotes around the name": "declare 'y[0]'=\"a[$x]\"",
    "declare, with a calculation": 'declare "y[0 + 0]=a[$x]"',
    "a reference": "declare -n r='y[0]'; r=\"a[$x]\"",
    "an assignment": 'y["0"]="a[$x]"',
}
CASES = [
    *(pytest.param(HELD + command, id=f"subscript of {name}") for name, command in ELEMENTS.items()),
    *(pytest.param(f"x={{v}}; {command}; (( y ))", id=f"element set by {name}") for name, command in STORED.items()),
]


@pytest.mark.parametrize("command", CASES)
@pytest.mark.parametrize("value", [BARE, LISTED])
def test_a_value_does_not_reach_the_subscript_of_an_element(command: str, value: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert runs_unchecked(command, value, unchecked), "the hidden command does not run here, the case proves nothing"
    result, error = run(command, checked, v=value)
    assert not (checked / "MARK").exists(), f"{value!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


ORDINARY = [
    'f() { local msg="$1"; echo "$msg"; }; f {v}',
    'f() { local msg=$1; echo "$msg"; }; f {v}',
    'f() { local msg="[$1]"; echo "$msg"; }; f {v}',
    'f() { local level=$1 msg="log: $2"; echo "$level $msg"; }; f info {v}',
    'f() { declare -r msg="$*"; echo "$msg"; }; f {v}',
    'log() { local ts=$(date +%F); echo "[$ts] $*"; }; log {v}',
    'x={v}; export y="[$x]"; echo "$y"',
    "read -r 'a[0]' <<< {v}; echo \"${a[0]}\"",
    "a=(1 2); unset 'a[0]'; echo {v}",
    "read -r -p 'go [y/n] ' z <<< y; echo {v}",
    "readonly NOTE='x[a] b'; echo {v}",
    'echo "row[main]={v}"',
    "echo 'x[k] is (ok)' {v}",
    "sed 's/a[k]=/x/' <<< {v}",
]


@pytest.mark.parametrize("command", ORDINARY)
@pytest.mark.parametrize("value", [TEXT, "a `b` ok", "it's $(on) it", "(see `a`) $(b)"])
def test_an_ordinary_function_or_element_takes_code_as_text(command: str, value: str, tmp_path: Path) -> None:
    result, error = run(command, tmp_path, v=value)
    assert result.status is S.SUCCEEDED, error
    assert value in result.outputs["stdout"]


def test_a_declared_element_takes_code_unless_it_looks_like_a_list(tmp_path: Path) -> None:
    command = 'declare "a[0]={v}"; echo "${a[0]}"'
    for value in (TEXT, "a `b` ok", "it's $(on) it"):
        result, error = run(command, tmp_path, v=value)
        assert result.status is S.SUCCEEDED and value in result.outputs["stdout"], error
    result, error = run(command, tmp_path, v="(see `a`) $(b)")
    assert result.status is S.TERMINAL and "was not run" in error, error
