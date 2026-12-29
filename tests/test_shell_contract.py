"""The statements of ``docs/guide/tasks.rst`` about ShellTask, each with a command that shows it.

``{value}`` in the guide is ``{v}`` here. *READ* names a text of the guide that has to be there.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import stage

GUIDE = (Path(__file__).parents[1] / "docs" / "guide" / "tasks.rst").read_text(encoding="utf-8")
SUBSCRIPT = "a[$(touch MARK)]"
BREAKS_OUT = ["$(touch MARK)", "`touch MARK`", "'; touch MARK; '", '"; touch MARK; "', "x\ntouch MARK\n", SUBSCRIPT]
FILES = {"count.txt": "4\n", "place.txt": "old\n", "report.txt": "r\n", "notes.txt": "n\n", "file": "a\nb\n"}


def execute(command: str, cwd: Path, env: dict[str, str] | None = None, **values: Any) -> Any:
    for name, text in FILES.items():
        (cwd / name).write_text(text)
    context = {
        "command": command,
        "shell": shutil.which("bash"),
        "cwd": str(cwd),
        "stdin": "",
        "env": env or {},
        **values,
    }
    return ShellTask().execute(stage("s", "x", context=context))


def refused(result: Any) -> bool:
    return result.status == S.TERMINAL and "the value of {v}" in str(result.context.get("error"))


def printed(result: Any) -> str:
    assert result.status == S.SUCCEEDED, result.context
    return str(result.outputs["stdout"])


@pytest.mark.parametrize("value", [*BREAKS_OUT, "O'Brien; rm -rf ~"])
@pytest.mark.parametrize("command", ["echo {v}", "echo '{v}'", 'echo "{v}"', 'echo "$(echo {v})"', "cat <<E\n{v}\nE"])
def test_a_value_is_text_in_each_place(command: str, value: str, tmp_path: Path) -> None:
    assert printed(execute(command, tmp_path, v=value)).strip() == value.strip()
    assert not (tmp_path / "MARK").exists()


def test_a_backslash_keeps_the_braces(tmp_path: Path) -> None:
    assert "``'a '\\{key}' b'``" in GUIDE
    assert printed(execute(r"echo 'a '\{v}' b' \{v} ${v}", tmp_path, v="x")).strip() == "a {v} b {v}"
    assert printed(execute(r"echo '\{v}'", tmp_path, v="x")).strip() == r"\x"


ONLY_CERTAIN = {
    "a pattern": ("x=$(case a in {v}) echo b;; esac)", "$(touch MARK)", "a"),
    "a default": ('echo "${VAR:-{v}}"', "$(touch MARK)", "a"),
    "the end of a here-document": ("cat <<E\n{v}\nE", "x\nE\ntouch MARK", "x"),
    "arithmetic": ("echo $(({v}))", SUBSCRIPT, "12"),
    "an arithmetic command": ("(({v}))", SUBSCRIPT, "12"),
    "old arithmetic": ("echo $[{v}]", SUBSCRIPT, "12"),
    "an operand": ("[[ {v} -eq 1 ]]", SUBSCRIPT, "1"),
    "an empty operand": ("[[ {v} -lt 1 ]]", SUBSCRIPT, ""),
    "let": ("let {v}", SUBSCRIPT, "12"),
    "declare -i": ("declare -i n={v}", SUBSCRIPT, "12"),
    "an offset": ("s=text; echo ${s:{v}}", SUBSCRIPT, "1"),
    "a length": ("s=text; echo ${s:0:{v}}", SUBSCRIPT, "1"),
    "a subscript": ("m=(1 2); echo ${m[{v}]}", SUBSCRIPT, "1"),
    "a key": ("declare -A m; m[{v}]=1", "$(touch MARK)", "two words; and [more]"),
    "a name": ("[[ -v {v} ]] || :", SUBSCRIPT, "HOME"),
    "a reference": ("declare -n r={v}", SUBSCRIPT, "HOME"),
    "a list": ("declare -a m={v}", "($(touch MARK))", "two words; and [more]"),
}


@pytest.mark.parametrize(("command", "hidden", "plain"), ONLY_CERTAIN.values(), ids=ONLY_CERTAIN)
def test_a_place_that_takes_only_certain_values(command: str, hidden: str, plain: str, tmp_path: Path) -> None:
    result = execute(command, tmp_path, v=hidden)
    assert result.status == S.TERMINAL and "value" in str(result.context["error"])
    assert not (tmp_path / "MARK").exists()
    result = execute(command, tmp_path, v=plain)
    assert "{v}" not in str(result.context.get("error")), result.context


REFUSES = {
    "a variable": ("x={v}; echo $((x))", "x={value}; echo $((x))"),
    "a function": ("f() { let $1; }; f {v}", "through a variable, a function, a file or a pipe"),
    "a file": ("echo {v} > f; read x < f; let x", "through a variable, a function, a file or a pipe"),
    "a pipe": ("echo {v} | (read x; let x)", "through a variable, a function, a file or a pipe"),
    "bash -c": ("export x={v}; bash -c 'let x'", "``bash -c``, ``eval``"),
    "eval": ("x={v}; eval 'let x'", "``bash -c``, ``eval``"),
    "env": ("x={v}; env y=\"$x\" bash -c 'let y'", "``env``, ``xargs``, ``find -exec``, ``flock``"),
    "xargs": ("export x={v}; echo 1 | xargs bash -c 'let x'", "``env``, ``xargs``, ``find -exec``, ``flock``"),
    "find": ("export x={v}; find . -maxdepth 0 -exec bash -c 'let x' \\;", "``env``, ``xargs``, ``find -exec``"),
    "flock": ("export x={v}; flock lock bash -c 'let x'", "``env``, ``xargs``, ``find -exec``, ``flock``"),
    "a prompt": ("x={v}; echo ${x@P}", "``${name@P}``, ``PS4``"),
    "code of another program": ("x={v}; echo 'x tel' | rev | bash", "``echo 'x tel' | rev | bash``"),
    "a hidden part of a trap": (
        'msg={v}; dir=$(cat place.txt); trap "rm -rf $dir" EXIT',
        'msg={value}; dir=$(cat place.txt); trap "rm -rf $dir" EXIT',
    ),
    "a file and hidden code": (
        "dir=$(cat place.txt); echo {v} > f; bash -c \"ls '$dir'\"",
        "echo {value} > f; bash -c \"ls '$dir'\"",
    ),
    "a number from a file": (
        'msg={v}; n=$(cat count.txt); echo $((n + 1)) "$msg"',
        'msg={value}; n=$(cat count.txt); echo $((n + 1)) "$msg"',
    ),
    "the last word": ("echo {v}; echo $(( $(./count) ))", "``echo {value}; echo $(( $(./count) ))``"),
    "a part beside another text": (
        'x={v}; line=$(cat place.txt); d=${line:0:1}; n="a[$d$x]"; let "$n"',
        'd=${line:0:1}; n="a[$d$x]"',
    ),
    "a shell in awk": (
        'export x={v}; awk \'BEGIN{system("bash -c \\"let x\\"")}\'',
        """awk 'BEGIN{system("bash -c \\"let x\\"")}'""",
    ),
    "a lock behind another program": (
        'code=$(cat place.txt); export x={v}; taskset -c 0 flock lock -c "$code"',
        'taskset -c 0 flock lock -c "$code"',
    ),
    "a copy of a shell": ("cp /bin/bash ./b; export x={v}; ./b -c 'let x'", "visibly copies or links a shell"),
    "a form that is not read": ("coproc :; echo {v}", "such as a coprocess, ``select``, ``alias``"),
}


@pytest.mark.parametrize(("command", "read"), REFUSES.values(), ids=REFUSES)
def test_a_command_refuses_a_value_that_it_evaluates(command: str, read: str, tmp_path: Path) -> None:
    assert read in " ".join(GUIDE.split()) or read in GUIDE, f"the guide does not say {read!r}"
    result = execute(command, tmp_path, v=SUBSCRIPT)
    assert refused(result), f"the value was taken in {command!r}"
    assert not (tmp_path / "MARK").exists() and not (tmp_path / "f").exists()
    result = execute(command, tmp_path, v="12")
    assert "{v}" not in str(result.context.get("error")), result.context


TAKES = {
    "a pattern of grep": ("grep -- {v} notes.txt", "grep -- {pattern} notes.txt"),
    "an argument of code": (
        'bash -c \'mkdir -p -- "$1" && cp -- report.txt "$1"\' _ {v}',
        'bash -c \'mkdir -p -- \\"$1\\" && cp -- report.txt \\"$1\\"\' _ {directory}',
    ),
    "a trap that reads the variable": (
        "msg={v}; dir=$(cat place.txt); trap 'rm -rf \"$dir\"' EXIT",
        "trap 'rm -rf \"$dir\"' EXIT",
    ),
    "an argument beside a file": (
        'dir=$(cat place.txt); echo {v} > f; bash -c \'ls "$1"\' _ "$dir"',
        'bash -c \'ls "$1"\' _ "$dir"',
    ),
    "a number without the variable": (
        "n=$(cat count.txt); echo $((n + 1)) {v}",
        "n=$(cat count.txt); echo $((n + 1)) {value}",
    ),
    "a program that prints digits": ('x={v}; n=$(wc -l < file); echo $((n)) "$x"', "such as ``wc -l < file``"),
    "a counter": ('n=$((n + 1)); echo "$n: {v}"', 'n=$((n + 1)); echo "$n: {value}"'),
    "an argument": ("bash -c 'echo \"$1\"' _ {v}", "bash -c 'echo \"$1\"' _ {value}"),
    "a function": (
        'run() { "$@"; }; run git commit -m {v}',
        'a function ``run() { "$@"; }`` that is called with ``run git commit -m {value}``',
    ),
    "a script file": ("bash deploy.sh {v}", "bash deploy.sh {value}"),
    "an argument of sh": ("sh -c 'echo \"$1\"' _ {v}", "sh -c 'echo \"$1\"' _ {value}"),
    "an argument from xargs": (
        "echo {v} | xargs -d '\\n' sh -c 'echo \"$1\"' _",
        "xargs -d '\\n' sh -c 'echo \"$1\"' _",
    ),
    "a plain test": ('n={v}; [ "$n" -gt 3 ] || :', '[ "$n" -gt 3 ]'),
}


@pytest.mark.parametrize("value", BREAKS_OUT)
@pytest.mark.parametrize(("command", "read"), TAKES.values(), ids=TAKES)
def test_a_safe_pattern_takes_any_value(command: str, read: str, value: str, tmp_path: Path) -> None:
    assert read in " ".join(GUIDE.split()) or read in GUIDE, f"the guide does not say {read!r}"
    result = execute(command, tmp_path, v=value)
    assert not refused(result), result.context
    assert not (tmp_path / "MARK").exists()


@pytest.mark.parametrize("value", [value for value in BREAKS_OUT if "/" not in value])
def test_the_directory_of_the_example_is_made(value: str, tmp_path: Path) -> None:
    command = 'bash -c \'mkdir -p -- "$1" && cp -- report.txt "$1"\' _ {directory}'
    assert printed(execute(command, tmp_path, directory=value)) == ""
    assert (tmp_path / value / "report.txt").read_text() == "r\n"


@pytest.mark.parametrize("value", BREAKS_OUT)
def test_a_value_in_env_is_text(value: str, tmp_path: Path) -> None:
    assert 'git commit -m \\"$MESSAGE\\"' in GUIDE
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    command = 'git -c user.name=n -c user.email=e commit -q --allow-empty -m "$MESSAGE" && git log --format=%B'
    text = printed(execute(command, tmp_path, env={"MESSAGE": value}))
    assert text.strip() == value.strip() and not (tmp_path / "MARK").exists()


def test_the_test_of_a_number_stops_a_hidden_command(tmp_path: Path) -> None:
    number = "case $COUNT in ''|*[!0-9]*) exit 2;; esac"
    assert f"``{number}``" in GUIDE
    execute("echo $((COUNT))", tmp_path, env={"COUNT": SUBSCRIPT})
    assert (tmp_path / "MARK").exists(), "the variable is not evaluated, the test of the number proves nothing"
    (tmp_path / "MARK").unlink()
    for value in (SUBSCRIPT, "", "1 2", "x"):
        assert execute(f"{number}; echo $((COUNT))", tmp_path, env={"COUNT": value}).status == S.TERMINAL
    assert not (tmp_path / "MARK").exists()
    assert printed(execute(f"{number}; echo $((COUNT))", tmp_path, env={"COUNT": "41"})).strip() == "41"


def test_a_placeholder_is_not_replaced_in_env(tmp_path: Path) -> None:
    assert printed(execute('echo "$MESSAGE"', tmp_path, env={"MESSAGE": "{v}"}, v="x")).strip() == "{v}"


@pytest.mark.parametrize(
    "command",
    ['bash -c "echo {v}"', 'eval "echo {v}"', "bash -c {v}", "eval {v}", 'sh -c "echo {v}"', "echo {v} > f; bash f"],
)
def test_a_value_that_is_a_part_of_code_runs(command: str, tmp_path: Path) -> None:
    for text in ('In ``bash -c "echo {value}"`` and ``eval "echo {value}"`` the second shell reads the value as code',):
        assert text in " ".join(GUIDE.split())
    execute(command, tmp_path, v="$(touch MARK)")
    assert (tmp_path / "MARK").exists()


@pytest.mark.parametrize("command", ["coproc :; echo {v}", "coproc :; x=ab; echo ${x:0:1} {v}"])
def test_a_command_that_is_not_read_takes_words(command: str, tmp_path: Path) -> None:
    assert not refused(execute(command, tmp_path, v="release-1.2"))
    assert refused(execute(command, tmp_path, v="two words")) is ("${x" in command)
    assert refused(execute(command, tmp_path, v="$x"))


def test_an_error_of_the_check_names_the_key_and_the_reason(tmp_path: Path) -> None:
    error = str(execute("x={v}; echo $((x))", tmp_path, v=SUBSCRIPT).context["error"])
    assert "{v}" in error and "arithmetic" in error and "tests the value itself" in error


BOTH = {
    "a directory in PATH that the command can write": (
        'x={v}; PATH=.:$PATH; n=$(wc -l < file); echo $((n)) "$x"',
        'x={v}; PATH=/opt/bin:$HOME/.cargo/bin:$PATH; n=$(wc -l < file); echo $((n)) "$x"',
        "``/opt/bin`` or ``$HOME/.cargo/bin`` changes nothing",
    ),
    "a program of the command": (
        'x={v}; echo : > wc; n=$(wc -l < file); echo $((n)) "$x"',
        'x={v}; echo : > other; n=$(wc -l < file); echo $((n)) "$x"',
        "if the command writes a file with that name",
    ),
    "an option that is not known": (
        'x={v}; n=$(wc --own < file); echo $((n)) "$x"',
        'x={v}; n=$(wc --lines < file); echo $((n)) "$x"',
        "With another option, or with a word that can be an option and is not known",
    ),
    "a program that uses SHELL": (
        "export x={v}; split --filter 'let x' file",
        "export x={v}; split --filter 'cat > \"$FILE\"' file",
        "``split --filter``, ``flock -c``, ``script -c`` or ``vim``",
    ),
    "code that is made of parts": (
        'x={v}; dir=$(cat place.txt); eval "ls $dir"; : "$x"',
        'x={v}; dir=$(cat place.txt); eval \'ls "$dir"\'; : "$x"',
        "The same holds for code with a part that the command does not show",
    ),
}


@pytest.mark.parametrize(("command", "other", "read"), BOTH.values(), ids=BOTH)
def test_a_statement_with_two_sides(command: str, other: str, read: str, tmp_path: Path) -> None:
    assert read in " ".join(GUIDE.split()), f"the guide does not say {read!r}"
    assert refused(execute(command, tmp_path, v=SUBSCRIPT)), f"the value was taken in {command!r}"
    result = execute(other, tmp_path, v=SUBSCRIPT)
    assert not refused(result), result.context
    assert not (tmp_path / "MARK").exists()


@pytest.mark.parametrize(
    ("command", "value", "taken"),
    [
        ("x={v}; let x", "`cmd`", False),
        ("x={v}; let x", "two words", True),
        ("x={v}; let x", "2026-12-29", True),
        ("x={v}; let x", "a[(touch MARK)]", True),
        ("x={v}; s='$'; let \"a[$s$x\"", "(touch MARK)]", False),
        (r"x={v}; printf -v y '%b' \"$x\"; let y", r"a[\x24(touch MARK)]", False),
        ("x={v}; let x", "a[%24(touch MARK)]", True),
        ('x={v}; y=$(base64 -d <<< "$x"); let y', "YVs=", False),
        ('x={v}; y=$(base64 -d <<< "$x"); let y', "123456", True),
        ('x={v}; y=$(base64 -d <<< "$x"); let y', "1234567", False),
    ],
)
def test_which_values_can_become_a_command(command: str, value: str, taken: bool, tmp_path: Path) -> None:
    for text in (
        "a ``$`` or a backquote",
        "a ``(`` or ``{``, when the command",
        "a code such as ``\\x24``",
        "a code such as ``%24``",
        "a number of up to six digits",
    ):
        assert text in " ".join(GUIDE.split())
    assert refused(execute(command.replace(r"\"", '"'), tmp_path, v=value)) is not taken
    assert not (tmp_path / "MARK").exists()


def test_a_value_that_names_a_variable_with_a_command(tmp_path: Path) -> None:
    assert "refuses a value that can name this variable in an evaluated text" in " ".join(GUIDE.split())
    assert refused(execute("n={v}; echo $((n))", tmp_path, env={"other": SUBSCRIPT}, v="other"))
    assert not refused(execute("n={v}; echo $((n))", tmp_path, env={"other": SUBSCRIPT}, v="12"))
    assert not refused(execute("n={v}; echo $((n))", tmp_path, env={"other": "1"}, v="other"))
    assert refused(execute("coproc :; echo {v}", tmp_path, env={"other": SUBSCRIPT}, v="word"))
    assert not (tmp_path / "MARK").exists()
