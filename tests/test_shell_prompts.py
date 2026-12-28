from __future__ import annotations

from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from tests.test_shell_reach import BARE, BEHIND, END, SEEN, TEXT, run, runs_unchecked

OPEN = "(touch MARK)"
SIGN = r"printf -v s '\x24'; "
PROMPTS = {
    "PS4 from read": ("read -r PS4 <<< {v}; set -x; :", BARE),
    "PS4 from printf": ("printf -v PS4 %s {v}; set -x; :", BARE),
    "PS4 from a loop": ("for PS4 in {v}; do set -x; :; done", BARE),
    "PS4 from mapfile": ("mapfile -t PS4 <<< {v}; set -x; :", BARE),
    "PS4 by a name in a variable": ('n=PS4; export "$n"={v}; set -x; :', BARE),
    "PS4 by the name of another program": ("n=$(echo PS4); read -r $n <<< {v}; set -x; :", BARE),
    "PS4 by a reference": ('f() { local -n r=$1; read -r r <<< "$2"; }; f PS4 {v}; set -x; :', BARE),
    "BASH_ENV from read": ("read -r BASH_ENV <<< {v}; export BASH_ENV; bash -c :", BARE),
    "BASH_ENV by a name in a variable": ('n=BASH_ENV; env "$n="{v} bash -c :', BARE),
    "BASH_ENV by a name in two parts": ("n=BASH; env ${n}_ENV={v} bash -c :", BARE),
    "BASH_ENV by an assignment in a variable": ('m=BASH_ENV=; m+={v}; env "$m" bash -c :', BARE),
    "BASH_ENV by an assignment in a file": ("printf 'BASH_ENV=%s' {v} > e; env \"$(cat e)\" bash -c :", BARE),
    "BASH_ENV by a function and a file": (
        'export o={v}; c=$(printenv o); h() { j=$2; }; h q "$c"; '
        'printf \'BASH_ENV=%s\' "$j" > e; env "$(cat e)" bash -c :',
        BARE,
    ),
    "BASH_ENV by a here-document and a file": (
        'echo {v} > f; read -r c < f; j=$(cat <<E\n$c\nE\n); printf \'BASH_ENV=%s\' "$j" > e; env "$(cat e)" bash -c :',
        BARE,
    ),
    "PS4 behind a dollar": (f'{SIGN}PS4="$s"{{v}}; set -x; :', OPEN),
    "PS4 from read behind a dollar": (f'{SIGN}read -r PS4 <<< "$s"{{v}}; set -x; :', OPEN),
    "an expanded prompt behind a dollar": (f'{SIGN}x="$s"{{v}}; echo "${{x@P}}"', OPEN),
    "BASH_ENV behind a dollar": (f'{SIGN}export BASH_ENV="$s"{{v}}; bash -c :', OPEN),
    "a list behind a dollar": (f'{SIGN}declare -a x; declare "x=($s"{{v}}")"', OPEN),
    "words of compgen behind a dollar": (f'{SIGN}compgen -W "$s"{{v}}', OPEN),
}
NAMES = {
    "a reference": ('declare -n r=x; r={v}; b={seen}; let "a$b$x"', END),
    "a reference with a dollar": (f'{SIGN}declare -n r=x; r={{v}}; let "a[$s$x"', BEHIND),
    "a reference in a function": (f'{SIGN}f() {{ local -n r=$1; r=$2; }}; f result {{v}}; let "a[$s$result"', BEHIND),
    "a here-document": ('b={seen}; x=$(cat <<E\n{v}\nE\n); let "a$b$x"', END),
    "a dollar in a quoted here-document": ("s=$(cat <<'E'\n$\nE\n); x={v}; let \"a[$s$x\"", BEHIND),
    "a here-document that joins": ('echo {v} > f; read -r x < f; b={seen}; j=$(cat <<E\na$b$x\nE\n); let "$j"', END),
    "the last argument": ('b={seen}; set -- q {v}; x=${@: -1}; let "a$b$x"', END),
    "the argument by its number": ('b={seen}; set -- q {v}; x=${!#}; let "a$b$x"', END),
    "a digit that becomes a bracket": (
        "b=$(printf 123456789 | wc -c | tr 0-9 'R-]'); x=$(echo {v}); let \"a$b$x\"",
        END,
    ),
    "a name that a glob finds": (
        "b=$(wc -c /usr/bin/? | cut -d/ -f4 | tr -d 'a-zA-Z0-9 \\n'); x=$(echo {v}); let \"a$b$x\"",
        END,
    ),
    "a character from awk": ('x=$(awk \'{printf "a%c%s", 91, $0}\' <<< {v}); let "$x"', END),
    "a character from sed": ("x=$(sed 's/^/a\\d091/' <<< {v}); let \"$x\"", END),
    "a character from a range": ("x=$(tr '0-9' 'T-]' <<< a7{v}); let \"$x\"", END),
    "a character from python": (
        'x=$(python3 -c \'import sys; print("a" + chr(91) + sys.argv.pop())\' {v}); let "$x"',
        END,
    ),
}
SPLIT = {
    "a backslash and an x": (r"""s=\\; x={v}; printf -v j %b "a[$s$x"; let "$j" """, "x24(touch MARK)]"),
    "a backslash and an octal number": (r"""s=\\; x={v}; printf -v j %b "a[$s$x"; let "$j" """, "044(touch MARK)]"),
    "the middle of a long escape": (r"""s='\u002'; x={v}; j=$(echo -e "a[$s$x"); let "$j" """, "4(touch MARK)]"),
    "the middle of an octal escape": (r"""s='\04'; x={v}; j="a[$s$x"; let "${j@E}" """, "4(touch MARK)]"),
    "a value beside itself": (r"""x={v}; j="$x$x"; j=${j@E}; let "a[$j]" """, r"4(touch MARK)\x2"),
}
CASES = [
    *(pytest.param(*case, id=name) for name, case in PROMPTS.items()),
    *(pytest.param(command.replace("{seen}", SEEN), value, id=name) for name, (command, value) in NAMES.items()),
    *(pytest.param(*case, id=f"split at {name}") for name, case in SPLIT.items()),
]


@pytest.mark.parametrize(("command", "value"), CASES)
def test_a_value_does_not_reach_a_text_that_bash_expands(command: str, value: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert runs_unchecked(command, value, unchecked), "the hidden command does not run here, the case proves nothing"
    result, error = run(command, checked, v=value)
    assert not (checked / "MARK").exists(), f"{value!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


@pytest.mark.parametrize(
    "command",
    [
        "PS4='+ '; set -x; echo {v}",
        "read -r PS4 <<< '+ '; echo {v}",
        "ENV=prod; export ENV; n=$((1+1)); bash -c 'echo \"$ENV $1\"' _ {v}",
        "ENV=prod bash -c 'echo \"$1\"' _ {v}",
        "BASH_ENV=/dev/null; export BASH_ENV; bash -c 'echo \"$1\"' _ {v}",
        "read -r q r <<< '4 5'; n=$((q+r)); echo $n {v}",
        "q=$(cat <<E\n4\nE\n); n=$((q+1)); cat <<E\n$n {v}\nE",
        "q=$(ls | wc -l | tr -d ' '); (( q >= 0 )) && echo {v}",
        "env MSG={v} bash -c 'echo \"$MSG\"'",
        'ENV={stage}; n=$((1+1)); echo "$ENV" {v}',
        "q=$(printf %s%s {v} {stage}); [[ -n $q ]]; n=$((1+1)); echo {v}",
        "declare -n u=q; u=7; n=$((q+1)); echo $n {v}",
        "code=$(ls {v} . 2>/dev/null | wc -l); [[ $code -gt 0 ]]; echo {v}",
        'code=$(printf %s {v} | tr a-z A-Z | cut -c1); n=$((1+1)); echo "$code" {v}',
        "set -- a b; n=$(($#+1)); echo $n ${@: -1} {v}",
        "s='$'; n=$((1+1)); echo \"$s$n\" {v}",
        'x={v}; n=$((1+1)); echo "$x$x"',
    ],
)
@pytest.mark.parametrize("value", ["(see the docs)", "4(b) and c", "x24(b)", '{"a": 1}', TEXT])
def test_an_ordinary_command_beside_a_prompt_or_a_reference_takes_text(
    command: str, value: str, tmp_path: Path
) -> None:
    result, error = run(command, tmp_path, v=value, stage="prod")
    assert result.status is S.SUCCEEDED, error
    assert value in result.outputs["stdout"]
