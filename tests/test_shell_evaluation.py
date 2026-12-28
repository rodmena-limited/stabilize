from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import stage

HIDDEN = "a[$(touch MARK)]"
TEXT = "see [the docs](https://example.com) and run `make all` for $(cost)"


def run(command: str, cwd: Path, shell: str = "bash", **values: Any) -> tuple[Any, str]:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"no {shell} here")
    context = {"command": command, "shell": executable, "cwd": str(cwd), "stdin": "", **values}
    result = ShellTask().execute(stage("s", "x", context=context))
    return result, str(result.context.get("error") or "") if result.status == S.TERMINAL else ""


SPELLINGS = {
    "an option in quotes": ("x={v}; printf '-v' \"$x\" 1", HIDDEN),
    "an option in dollar quotes": ("x={v}; printf $'\\x2dv' \"$x\" 1", HIDDEN),
    "a quote inside the word": ("x={v}; r'e'ad \"$x\" <<<1", HIDDEN),
    "a continued line": ('x={v}; printf \\\n-v "$x" 1', HIDDEN),
    "an option in the value": ('x={v}; printf "$x" 1', "-v" + HIDDEN),
    "an option that the shell splits off": ("x={v}; [ $x ]", "-v a[$(touch${IFS}MARK)]"),
    "a word in a variable": ('c=printf; x={v}; $c -v "$x" 1', HIDDEN),
    "a separator in quotes": ('x={v}; read -p "a;b" "$x" <<<1', HIDDEN),
    "joined options": ('x={v}; true & wait -np "$x"', HIDDEN),
    "an offset of the arguments": ("x={v}; echo ${@:$x}", HIDDEN),
    "a key in a list": ("x={v}; list=([$x]=1)", "$(touch MARK)"),
    "a list for a variable that has one": ("r=(1); declare r={v}", "($(touch MARK))"),
    "a list around the value": ('x={v}; declare -a r="($x)"', "$(touch MARK)"),
    "a subscript in quotes": ("x={v}; a=(1); unset 'a[$x + 1]'", HIDDEN),
    "a loop over a number of the shell": ("for RANDOM in {v}; do :; done", HIDDEN),
    "arithmetic after an exclamation mark": ("!(( {v} ))", HIDDEN),
    "a word of two variables": ('a=pri; b=ntf; x={v}; $a$b -v "$x" 1', HIDDEN),
    "a word with an empty variable": ('x={v}; l${NOTSET}et "$x"', HIDDEN),
    "a word with an empty substitution": ('x={v}; l$()et "$x"', HIDDEN),
    "a command and its option in a variable": ('c="printf -v"; x={v}; $c "$x" 1', HIDDEN),
    "a command and its option in a list": ('c=(printf -v); x={v}; "${c[@]}" "$x" 1', HIDDEN),
    "a word in a second variable": ('c=let; d=$c; x={v}; "$d" "$x"', HIDDEN),
    "a word that is a default": ('x={v}; ${NOTSET:-let} "$x"', HIDDEN),
    "a word that grows": ('c=l; c+=et; x={v}; $c "$x"', HIDDEN),
    "a word of a loop": ('x={v}; for c in let; do $c "$x"; done', HIDDEN),
    "a word that a command prints": ('x={v}; $(printf l)et "$x"', HIDDEN),
    "a word in an alias": ('x={v}; shopt -s expand_aliases; alias q=let\nq "$x"', HIDDEN),
    "an option among the arguments": ('x={v}; set -- -v; printf "$@" "$x" 1', HIDDEN),
    "words for a completion": ('x={v}; compgen -W "$x"', "$(touch MARK)"),
}


@pytest.mark.parametrize("spelling", list(SPELLINGS))
def test_a_command_that_evaluates_a_variable_refuses_a_hidden_command(tmp_path: Path, spelling: str) -> None:
    command, value = SPELLINGS[spelling]
    result, error = run(command, tmp_path, v=value)
    assert not (tmp_path / "MARK").exists(), f"{value!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


@pytest.mark.parametrize(
    ("command", "first", "second"),
    [
        ('b={b}; a={a}; x="$a$b"; (( x ))', "a[", "$(touch MARK)]"),
        ('b={b}; a={a}; x="$a$b"; (( x ))', "a[$", "(touch MARK)]"),
        ("[ {a} {b} ]", "-v", HIDDEN),
        ('a={a}; b={b}; printf "$a$b" x', "-", "v" + HIDDEN),
    ],
    ids=["the subscript", "the substitution", "the option", "half of the option"],
)
def test_two_values_cannot_form_a_hidden_command(tmp_path: Path, command: str, first: str, second: str) -> None:
    result, error = run(command, tmp_path, a=first, b=second)
    assert not (tmp_path / "MARK").exists(), f"{first!r} and {second!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


def test_a_word_in_the_environment_of_the_stage_counts(tmp_path: Path) -> None:
    result, error = run('x={v}; $WORD "$x"', tmp_path, v=HIDDEN, env={"WORD": "let"})
    assert not (tmp_path / "MARK").exists()
    assert result.status is S.TERMINAL and "was not run" in error, error
    result, error = run("$WORD {v}", tmp_path, v=TEXT, env={"WORD": "echo"})
    assert (result.outputs or {}).get("stdout") == TEXT, error


def test_text_with_brackets_and_code_reaches_an_ordinary_script(tmp_path: Path) -> None:
    hidden, _ = run("x={v}; [ '-v' \"$x\" ]", tmp_path, v=HIDDEN)
    assert not (tmp_path / "MARK").exists() and hidden.status is S.TERMINAL
    scripts = {
        "if [[ -n {v} ]]; then echo {v}; fi": TEXT,
        "if [ -n {v} ]; then echo {v}; fi": TEXT,
        "printf '%s\\n' {v} | grep -v '^#'": TEXT,
        'read -r first rest <<< {v}; echo "$first"': "see",
        'args=(-n -e); echo "${args[@]}" {v}': TEXT,
        "x=abcdef; echo ${x:0:3} {v}": f"abc {TEXT}",
        "export NODE_ENV=test; echo {v}": TEXT,
        'tool=/usr/bin/printf; "$tool" %s {v}': TEXT,
        'flags="-n -e"; for one in a b; do echo $flags {v}; done': TEXT + TEXT,
        'dir=$(pwd); [ -d "$dir" ] && echo {v}': TEXT,
        'name=test; mode=read; echo "$name-$mode" {v}': f"test-read {TEXT}",
        "cat <<E\n[[ {v} ]] ((x))\nE": f"[[ {TEXT} ]] ((x))",
        "echo a | awk '{ n[$1]=1; print length(n) }'; echo {v}": f"1\n{TEXT}",
        "while read -r line; do echo {v}; done < <(echo 1)": TEXT,
    }
    got = {command: run(command, tmp_path, v=TEXT) for command in scripts}
    wrong = {c: (r.outputs or {}).get("stdout") or e for c, (r, e) in got.items() if r.status is not S.SUCCEEDED}
    assert not wrong, wrong
    assert {command: result.outputs["stdout"] for command, (result, _) in got.items()} == scripts


def test_a_shell_whose_words_are_not_known_refuses_every_hidden_command(tmp_path: Path) -> None:
    forms = {"a=(1 2); x={v}; echo $a[$x]": HIDDEN, 'x={v}; setopt promptsubst; print -P "$x"': "$(touch MARK)"}
    for command, value in forms.items():
        result, error = run(command, tmp_path, "zsh", v=value)
        assert not (tmp_path / "MARK").exists(), f"{value!r} ran in {command!r}"
        assert result.status is S.TERMINAL and "was not run" in error, error
    plain, error = run("echo {v}", tmp_path, "zsh", v="it's $5; `x`")
    assert (plain.outputs or {}).get("stdout") == "it's $5; `x`", error


def test_a_program_that_reads_quotes_in_its_own_way_takes_plain_values_only(tmp_path: Path) -> None:
    program = tmp_path / "reads-its-own-way"
    program.write_text('#!/bin/sh\nprintf "%s" "$2"\n')
    program.chmod(0o755)
    context = {"command": "say {v}", "shell": str(program), "v": "\\'; touch MARK; '"}
    refused = ShellTask().execute(stage("s", "x", context=context))
    assert refused.status is S.TERMINAL, refused.outputs
    assert "reads-its-own-way does not read quotes as sh does" in str(refused.context["error"])
    passed = ShellTask().execute(stage("s", "x", context={**context, "v": "v1.2-rc/3"}))
    assert passed.outputs["stdout"] == "say v1.2-rc/3"


def test_a_secret_number_is_a_number(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("DEBUG", logger="stabilize.tasks.shell"):
        result, error = run("echo $(( {pin} + 1 ))", tmp_path, pin="4711", secrets=["pin"])
    assert result.status is S.SUCCEEDED, error
    assert result.outputs["stdout"] == "4712"
    logged = [record.getMessage() for record in caplog.records if "executing" in record.getMessage()]
    assert len(logged) == 1 and "4711" not in logged[0], logged
