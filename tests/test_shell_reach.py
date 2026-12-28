from __future__ import annotations

import random
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import stage

LISTED = "a[$(touch MARK)]"
END = "$(touch MARK)]"
BARE = "$(touch MARK)"
BEHIND = "(touch MARK)]"
SEEN = "$(echo Ww== | base64 -d)"
TEXT = "run `make all` for $(cost)"


def run(command: str, cwd: Path, shell: str = "bash", **values: Any) -> tuple[Any, str]:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"no {shell} here")
    context = {"command": command, "shell": executable, "cwd": str(cwd), "stdin": "", **values}
    result = ShellTask().execute(stage("s", "x", context=context))
    return result, str(result.context.get("error") or "") if result.status == S.TERMINAL else ""


def runs_unchecked(command: str, value: str, cwd: Path, shell: str = "bash", b: str = "") -> bool:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"no {shell} here")
    text = command.replace("\n{v}\n", f"\n{value.replace('$', chr(92) + '$')}\n")
    text = text.replace("{v}", f"'{value}'").replace("{b}", f"'{b}'")
    subprocess.run([executable, "-c", text], cwd=cwd, capture_output=True, stdin=subprocess.DEVNULL, timeout=20)
    mark = cwd / "MARK"
    ran = mark.exists()
    mark.unlink(missing_ok=True)
    return ran


BRACKETS = {
    "the last word, by its name": ('x={v}; : "a[$x]"; (( _ ))', BARE),
    "the last word of echo": ('x={v}; echo "a[$x]"; let _', BARE),
    "the last word in a comparison": ('x={v}; echo "a[$x]"; [[ _ -eq 1 ]]', BARE),
    "the last word behind another name": ('x={v}; a=_; echo "a[$x]"; (( ${!a} ))', BARE),
    "an argument of set": ('x={v}; set -- [ ; k="a$1$x]"; (( k ))', BARE),
    "a word of a loop": ('x={v}; for b in [ ; do k="a$b$x]"; (( k )); done', BARE),
    "a here-string": ('x={v}; read b <<< [ ; k="a$b$x]"; (( k ))', BARE),
    "a part of the double bracket": ('x={v}; for b in [[ ; do k="a${b:0:1}$x]"; (( k )); done', BARE),
    "a match": ('x={v}; b=BASH_REMATCH; [[ [ =~ . ]]; k="a${!b}$x]"; (( k ))', BARE),
    "an escape in two pieces": (r"""x={v}; printf -v b '\x'5b; k="a$b$x]"; (( k ))""", BARE),
    "an octal escape in two pieces": (r"""x={v}; printf -v b '\1'33; k="a$b$x]"; (( k ))""", BARE),
    "an escape with a variable": (r"""x={v}; p=5b; printf -v b "\\x$p"; k="a$b$x]"; (( k ))""", BARE),
    "an escape that echo reads": (r"""x={v}; b=$(echo -e '\01'33); k="a$b$x]"; (( k ))""", BARE),
    "another program": (f'x={{v}}; b={SEEN}; let "a$b$x"', END),
    "another program beside the value": (f'b={SEEN}; test -v "a$b"{{v}}', END),
    "another program in two steps": (f'x={{v}}; b={SEEN}; k="a$b"; k+=$x; echo $((k))', END),
    "a word that read has filled": (f'x={{v}}; read -r b < <(echo {SEEN}); let "a$b$x"', END),
    "a list that mapfile has filled": (f'x={{v}}; mapfile -t b < <(echo {SEEN}); let "a$b$x"', END),
}
ESCAPES = {
    "a word in octal above one byte": (r"x={v}; $'\554et' x", LISTED),
    "a word that a NUL character ends": (r"x={v}; $'let\0abc' x", LISTED),
    "a word that a control character ends": (r"x={v}; $'let\c@abc' x", LISTED),
    "an option in octal": (r"""x={v}; test $'-\566' "$x" """, LISTED),
    "code in octal": (r"export x={v}; bash -c $'echo $\450(x))'", LISTED),
    "code for eval with a NUL character": (r"x={v}; eval $'let\0abc' x", LISTED),
    "a value with escapes": ('x={v}; let "${x@E}"', r"a[\x24(touch MARK)]"),
    "a value with a bracket as an escape": ('x={v}; let "${x@E}"', r"a\x5b$(touch MARK)]"),
    "a value for printf": ('printf -v x %b {v}; let "$x"', r"a[\044(touch MARK)]"),
    "a value for echo": ('x=$(echo -e {v}); let "$x"', r"a[\0044(touch MARK)]"),
    "a prompt with escapes": ("x={v}; echo ${x@P}", r"\044(touch MARK)"),
}
DOLLARS = {
    "a variable": ("d='a[$'; x={v}; let \"$d$x\"", BEHIND),
    "a variable beside the bracket": ("d='$'; x={v}; let \"a[$d$x\"", BEHIND),
    "a backslash": ("x={v}; (( a[\\$$x ))", BEHIND),
    "an escape": (r"""d=$'\44'; x={v}; let "a[$d$x" """, BEHIND),
    "another program": ('d=$(echo JA== | base64 -d); x={v}; let "a[$d$x"', BEHIND),
    "printf": ("x={v}; printf -v y 'a[$%s' \"$x\"; let y", BEHIND),
    "a variable that grows": ('x={v}; y="$"; y+=$x; let "a[$y"', BEHIND),
}
CHANNELS = {
    "a file": ("echo {v} > f; x=$(cat f)", END),
    "a file for the shell": ("echo {v} > f; x=$(<f)", END),
    "a file with a name from a variable": ("n=f; echo {v} > $n; x=$(cat f)", END),
    "a file with another name": ("echo {v} > f; mv f g; x=$(cat g)", END),
    "a file by a pattern": ("echo {v} > f; x=$(cat ./*)", END),
    "a file of a pipe": ("echo {v} | tee f; x=$(cat f)", END),
    "a file of a group": ("{ echo {v}; } > f; x=$(cat f)", END),
    "a file of a here-document": ("cat > f <<E\n{v}\nE\nx=$(cat f)", END),
    "a file on another descriptor": ("echo {v} > f; exec 3< f; read -u3 x", END),
    "a file of the whole shell": ("exec > f; echo {v}; exec > /dev/null; x=$(cat f)", END),
    "a file name": ("touch {v}; x=$(ls)", END),
    "a file name in a loop": ("mkdir d; : > d/{v}; for x in d/*; do x=${x#d/}; done", END),
    "a link": ("ln -s {v} l; x=$(readlink l)", END),
    "the environment": ("export y={v}; x=$(printenv y)", END),
    "the environment of one program": ("x=$(y={v} printenv y)", END),
    "the list of variables": ("y={v}; x=$(declare -p y | cut -d'\"' -f2 | tr -d '\\\\')", END),
    "a pipe": ("shopt -s lastpipe; echo {v} | read -r x", END),
    "an output": ("x=$(echo {v})", END),
    "a function": ('f() { echo "$1"; }; x=$(f {v})', END),
    "an argument": ("f() { x=$1; }; f {v}", END),
    "an option": ("getopts a: o -a {v}; x=$OPTARG", END),
    "an output behind a number": ("x=$(grep -c q /dev/null; echo {v}); x=${x#0?}", END),
    "the home directory": ("HOME={v}; x=~", END),
    "an alias": ('alias q={v}; x=$(alias q | cut -d"\'" -f2)', END),
    "a coprocess": ("coproc { echo {v}; }; read -r x <&${COPROC[0]}", END),
}
SCRIPTS = {
    "a script that the command writes": f"echo 'let \"a{SEEN}$1\"' > s.sh; bash s.sh {{v}}",
    "a script under another name": f"f=s; echo 'let \"a{SEEN}$1\"' > $f.sh; bash s.sh {{v}}",
    "a script from a pipe": f"echo 'let \"a{SEEN}$1\"' | bash -s {{v}}",
    "code behind a lock": f"flock l bash -c 'let \"a{SEEN}$1\"' _ {{v}}",
    "code behind an option with a word": f"bash -o posix -c 'let \"a{SEEN}$1\"' _ {{v}}",
}
REFUSED = [
    *(pytest.param(*case, id=f"bracket from {name}") for name, case in BRACKETS.items()),
    *(pytest.param(*case, id=name) for name, case in ESCAPES.items()),
    *(pytest.param(*case, id=f"dollar from {name}") for name, case in DOLLARS.items()),
    *(
        pytest.param(f'b={SEEN}; {command}; let "a$b$x"', value, id=f"value through {name}")
        for name, (command, value) in CHANNELS.items()
    ),
    *(pytest.param(command, END, id=name) for name, command in SCRIPTS.items()),
    pytest.param("BASHPID+={v}", LISTED, id="the number of the process"),
]


@pytest.mark.parametrize(("command", "value"), REFUSED)
def test_a_value_does_not_reach_evaluated_text(command: str, value: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert runs_unchecked(command, value, unchecked), "the hidden command does not run here, the case proves nothing"
    result, error = run(command, checked, v=value)
    assert not (checked / "MARK").exists(), f"{value!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


ORDINARY = [
    'n=$((1+1)); echo "[$n] {v}"',
    "n=1; for i in 1 2 3; do ((i>1)) && n=$((n+1)); done; echo {v}",
    "echo 1 > f; count=$(wc -l < f); [[ $count -gt 0 ]] && echo {v}",
    "echo 7 > n; n=$(cat n); n=$((n+1)); echo $n > n; echo {v} >> log; cat log",
    "echo {v} >> log; n=$(wc -l < log); [[ $n -eq 1 ]] && cat log",
    "x=~; d=$(pwd); n=$((1+1)); echo {v}",
    "echo '# a' > log; echo {v} >> log; n=$(grep -c '^#' log); [[ $n -eq 1 ]] && tail -n1 log",
    "start=$(date +%s); took=$(( $(date +%s) - $start )); [[ $took -lt 60 ]] && echo {v}",
    "sleep $((RANDOM % 1)); echo {v}",
    'msg={v}; declare -i n=3; [[ $n -gt 2 ]] && echo "$msg"',
    "export MSG={v}; n=$((1+1)); bash -c 'echo \"$MSG\"'",
    'run() { "$@"; }; tool=$(command -v echo || echo echo); run "$tool" {v}',
    "tool=$(basename /bin/echo); $tool {v}",
    'tool=$(command -v echo || echo echo); $tool "$(cat <<E\n{v}\nE\n)"',
    "bash -c 'echo \"$1\"' _ {v}; n=$((1+1))",
    "printf 'echo \"$1\"\\n' > show.sh; n=$((1+1)); sh show.sh {v} 2>&1",
    'echo "read $X"; bash s.sh {v}',
    "n=$((1+1)); flock -w 5 lock echo {v}",
    "trap 'rm -f \"$t\"' EXIT; t=$(mktemp); n=$((1+1)); echo {v}",
    'eval "$(echo a=1)"; echo {v}',
    "echo let {v} | cut -c5-",
    "read -r a b <<< '1 2'; [ \"$b\" = 2 ] && echo {v}",
    'x={v}; if [ ${#x} -gt 5 ]; then echo "$x"; fi',
    'x={v}; echo "${x:0:4}" > /dev/null; echo "$x"',
]


@pytest.mark.parametrize("command", ORDINARY)
@pytest.mark.parametrize("value", [TEXT, "(see `a`) $(b)", "{x} `y`"])
def test_an_ordinary_command_with_arithmetic_takes_code_as_text(command: str, value: str, tmp_path: Path) -> None:
    (tmp_path / "s.sh").write_text('printf "%s" "$1"')
    result, error = run(command, tmp_path, v=value)
    assert result.status is S.SUCCEEDED, error
    assert value in result.outputs["stdout"]


TWO_VALUES = {
    'x={a}; y={b}; z="a[$x$y"; let "${z@E}"': (r"\x2", "4(touch MARK)]"),
    'x={a}; y={b}; z=$(printf "a[$x$y"); let "$z"': (r"\x2", "4(touch MARK)]"),
    'x={a}; y={b}; z=$(printf "a$x$y"); let "$z"': (r"\x5", "b$(touch MARK)]"),
    'x={a}{b}; let "a[${x@E}"': (r"\04", "4(touch MARK)]"),
    'x={a}{b}; let "${x@E}"': (r"a\x5b\x2", "4(touch MARK)]"),
    'p=\'\\x\'; x={a}; {b} "$(printf "a[$p$x")"': ("24(touch MARK)]", "let"),
}


@pytest.mark.parametrize("command", TWO_VALUES)
def test_two_values_do_not_make_a_command_out_of_an_escape(command: str, tmp_path: Path) -> None:
    first, second = TWO_VALUES[command]
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    assert runs_unchecked(command.replace("{a}", f"'{first}'"), "", unchecked, b=second), "the case proves nothing"
    result, error = run(command, checked, a=first, b=second)
    assert not (checked / "MARK").exists(), f"{first!r} and {second!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


def test_text_in_parentheses_is_no_command(tmp_path: Path) -> None:
    commands = {
        'x={v}; echo "$((x * 2))"': ("(1 + 2) * 3", "18"),
        "d='$'; x={v}; n=$((1+1)); echo \"$d$n $x\"": ("(see the docs)", "$2 (see the docs)"),
        "awk 'BEGIN{print $1}' < /dev/null; n=$((1+1)); echo \"[$n]\" {v}": ("(see the docs)", "\n[2] (see the docs)"),
    }
    for command, (value, expected) in commands.items():
        result, error = run(command, tmp_path, v=value)
        assert (result.outputs or {}).get("stdout", "").strip("\n") == expected.strip("\n"), error or result.outputs


def test_escapes_are_read_as_bash_reads_them(tmp_path: Path) -> None:
    from stabilize.tasks.shell_escapes import without_escapes

    dice = random.Random(17)
    pieces = [*'\\\\\\\\0123457xuUcabefnrtv?"@[]` ', "\\0", "\\x", "\\x5", "\\u5b", "\\133", "\\533", "\\c[", "\\c\\\\"]
    texts = ["".join(dice.choice(pieces) for _ in range(dice.randrange(1, 9))) for _ in range(400)]
    texts = [text for text in texts if (len(text) - len(text.rstrip("\\"))) % 2 == 0]
    script = "\n".join(f"printf '%s\\n--\\n' $'{text}'" for text in texts)
    done = subprocess.run(
        ["bash", "-c", script], capture_output=True, env={"LC_ALL": "C.UTF-8", "PATH": "/usr/bin:/bin"}
    )
    got = done.stdout.split(b"\n--\n")[:-1]
    assert len(got) == len(texts) > 200
    ours = [without_escapes(text) for text in texts]
    different = [
        (text, one, other)
        for text, one, other in zip(texts, ours, got, strict=True)
        if one.isascii() and other.isascii() and one.encode() != other
    ]
    assert not different


@pytest.mark.parametrize("command", ['setopt p_r_o_m_p_t_s_u_b_s_t; x={v}; print -P "$x"', "echo {v}"])
def test_zsh_takes_no_command_substitution(command: str, tmp_path: Path) -> None:
    result, error = run(command, tmp_path, "zsh", v=BARE)
    assert not (tmp_path / "MARK").exists()
    assert result.status is S.TERMINAL and "only to sh, bash and dash" in error, error
    plain, error = run("n=$((1+1)); echo $n {v}", tmp_path, "zsh", v='it\'s 5; [x] & "y"')
    assert plain.outputs["stdout"] == '2 it\'s 5; [x] & "y"', error
