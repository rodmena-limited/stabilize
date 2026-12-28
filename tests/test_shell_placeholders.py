from __future__ import annotations

import logging
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import stage

VALUES = [
    "", "plain", "two words", " lead", "\ttab", "it's", "'", '"', "\\", "$", "a\\b", "ends\\\\", 'say "hi"', "é", "*",
    "~", "#x", "!x", "}", "{v}", "$HOME", "$'x'", "$(touch MARK)", "`touch MARK`", "; touch MARK;", "&& touch MARK",
    "'; touch MARK; '", '"; touch MARK; "', '"$(touch MARK)"', "line1\nline2", "EOF", "a\nEOF\ntouch MARK",
    "a[$(touch MARK)]", "2", "b,c", "1..3", "=x",
]  # fmt: skip


class Place(NamedTuple):
    command: str
    expected: Callable[[str], str]
    may_refuse: Callable[[str], bool] = lambda value: False
    shells: tuple[str, ...] = ("sh", "bash")


def bracketed(value: str) -> str:
    return f"[{value}]"


def ends_heredoc(value: str) -> bool:
    return "EOF" in value.split("\n")


def is_special(value: str) -> bool:
    return value != "plain"


PLACES = {
    "unquoted": Place("printf '[%s]' {v}", bracketed),
    "single_quotes": Place("printf '[%s]' 'a {v} b'", lambda v: f"[a {v} b]"),
    "double_quotes": Place("printf '[%s]' \"a {v} b\"", lambda v: f"[a {v} b]"),
    "joined_quotes": Place("printf '[%s]' x{v}'{v}'\"{v}\"", lambda v: f"[x{v}{v}{v}]"),
    "escaped_quotes": Place('printf \'[%s]\' "\\"{v}\\""', lambda v: f'["{v}"]'),
    "backslash_in_double_quotes": Place("printf '[%s]' \"\\{v}\"", lambda v: f"[\\{v}]"),
    "substitution": Place("printf '[%s]' \"$(printf '%s' {v})\"", bracketed),
    "quoted_in_substitution": Place('printf \'[%s]\' "$(printf \'%s\' "{v}")"', bracketed),
    "subshell": Place("(printf '[%s]' \"{v}\")", bracketed),
    "braces": Place("{ printf '[%s]' {v}; }", bracketed),
    "after_a_comment": Place("# it's {v}\nprintf '[%s]' {v}", bracketed),
    "after_a_heredoc": Place("cat <<EOF >/dev/null\nit's\nEOF\nprintf '[%s]' {v}", bracketed),
    "heredoc": Place("cat <<EOF\n[{v}]\nEOF", bracketed, ends_heredoc),
    "quoted_heredoc": Place("cat <<'EOF'\n[{v}]\nEOF", bracketed, ends_heredoc),
    "substitution_in_heredoc": Place("cat <<EOF\n[$(printf '%s' {v})]\nEOF", bracketed, ends_heredoc),
    "backquotes": Place("x=`printf '%s' {v}`; printf '[%s]' \"$x\"", bracketed),
    "backquotes_in_double_quotes": Place("printf '[%s]' \"`printf '%s' {v}`\"", bracketed),
    "case_in_substitution": Place(
        "printf '[%s]' \"$(case a in a) printf '%s' {v};; esac)\"", bracketed, is_special
    ),
    "parameter_default": Place("printf '[%s]' \"${UNSET_NAME:-{v}}\"", bracketed, is_special),
    "ansi_quotes": Place("printf '[%s]' $'a\\t{v}'", lambda v: f"[a\t{v}]", shells=("bash",)),
    "hash_behind_a_substitution": Place("printf '[%s]' $(echo a)#{v}", lambda v: f"[a#{v}]"),
    "hash_behind_backquotes": Place("printf '[%s]' `echo a`#{v}", lambda v: f"[a#{v}]"),
    "hash_behind_arithmetic": Place("printf '[%s]' $((1))#{v}", lambda v: f"[1#{v}]", lambda v: "[" in v),
    "hash_behind_an_escaped_space": Place("printf '[%s]' a\\ #{v}", lambda v: f"[a #{v}]"),
    "hash_on_the_next_line": Place("printf '[%s]' a\\\n#{v}", lambda v: f"[a#{v}]"),
    "in_the_text_of_a_parameter": Place("printf '[%s]' ${UNSET_NAME:-( #{v}}", lambda v: f"[(][#{v}]"),
    "number_before_a_redirection": Place("printf '[%s]' {v}>&1", bracketed),
    "number_before_a_digit_and_a_redirection": Place("printf '[%s]' {v}1>&1", lambda v: f"[{v}1]"),
    "in_braces": Place("printf '[%s]' {x{v}}", lambda v: f"[{{x{v}}}]", lambda v: "[" in v),
    "name_of_a_variable": Place("a=1; printf '[%s]' $a{v}", lambda v: f"[1{v}]"),
    "name_in_double_quotes": Place("a=1; printf '[%s]' \"$a{v}\"", lambda v: f"[1{v}]"),
    "name_in_a_heredoc": Place("a=1; cat <<EOF\n[$a{v}]\nEOF", lambda v: f"[1{v}]", ends_heredoc),
    "comment_in_backquotes": Place("x=`echo a # it is`{v}; printf '[%s]' \"$x\"", lambda v: f"[a{v}]", is_special),
    "value_in_a_comment_in_backquotes": Place("x=`echo a # {v}`; printf '[%s]' \"$x\"", lambda v: "[a]", is_special),
    "hash_behind_a_group": Place("(true)#{v}\nprintf '[%s]' {v}", bracketed, is_special),
    "comment_behind_a_group": Place("(true) #{v}\nprintf '[%s]' {v}", bracketed),
    "quotes_behind_a_process_id": Place("printf '[%s]' $$'a\\'{v} | sed 's/[0-9][0-9]*a/a/'", lambda v: f"[a\\{v}]"),
    "heredoc_with_a_joined_end": Place("cat <<EOF\n[\\\nEOF\n{v}]\nEOF", lambda v: f"[EOF\n{v}]", ends_heredoc),
    "backslash_in_backquotes": Place(
        "x=`printf '%s' \"\\\\\"{v}\"`; printf '[%s]' \"$x\"", lambda v: f'["{v}]', is_special
    ),
}  # fmt: skip

CASES = [pytest.param(name, shell, id=f"{name}-{shell}") for name in PLACES for shell in PLACES[name].shells]


def run(command: str, shell: str, cwd: Path, **values: Any) -> tuple[Any, str]:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"no {shell} here")
    context = {"command": command, "shell": executable, "cwd": str(cwd), **values}
    result = ShellTask().execute(stage("s", "x", context=context))
    return result, str((result.context.get("error") or result.context) if result.status == S.TERMINAL else "")


@pytest.mark.parametrize(("name", "shell"), CASES)
def test_a_value_arrives_as_text_or_the_command_is_not_run(tmp_path: Path, name: str, shell: str) -> None:
    place = PLACES[name]
    wrong = []
    filled = 0
    for value in VALUES:
        result, error = run(place.command, shell, tmp_path, v=value)
        if (tmp_path / "MARK").exists():
            (tmp_path / "MARK").unlink()
            wrong.append(f"{value!r} ran as a command")
        if result.status == S.TERMINAL and "was not run" in error and place.may_refuse(value):
            continue
        filled += 1
        got = (result.outputs or {}).get("stdout")
        if got != place.expected(value):
            wrong.append(f"{value!r} arrived as {got!r} {error}")
    assert not wrong, "\n".join(wrong)
    assert filled, "every value was refused"


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        pytest.param("v=shell; printf '[%s]' ${v}", "[shell]", id="shell_variable"),
        pytest.param("printf '[%s]' \\{v}", "[{v}]", id="escaped_brace"),
        pytest.param("printf '[%s]' {other}", "[{other}]", id="unknown_name"),
    ],
)
def test_text_that_is_not_a_placeholder_is_left_alone(tmp_path: Path, command: str, expected: str) -> None:
    result, error = run(command, "sh", tmp_path, v="context")
    assert (result.outputs or {}).get("stdout") == expected, error


@pytest.mark.parametrize(
    ("value", "expected"),
    [("41", "[42]"), ("-3", "[-2]"), ("0x1F", "[32]"), ("x[$(touch MARK)]", None), ("1; 2", None), ("HOME", None)],
    ids=["number", "negative", "hexadecimal", "substitution", "two_commands", "name"],
)
def test_shell_arithmetic_takes_a_number_only(tmp_path: Path, value: str, expected: str | None) -> None:
    result, error = run("printf '[%s]' $(( {v} + 1 ))", "bash", tmp_path, v=value)
    assert not (tmp_path / "MARK").exists(), "the value ran as a command"
    assert (result.outputs or {}).get("stdout") == expected, error
    assert ("was not run" in error) == (expected is None), error


EVALUATED = {
    "arithmetic": ("echo $(( {v} + 1 ))", "3"),
    "quoted_arithmetic": ('echo $(( "{v}" + 1 ))', "3"),
    "default_in_arithmetic": ("echo $(( ${none:-{v}} + 1 ))", "3"),
    "subscript_in_arithmetic": ("a=(5 6 7); echo $(( a[{v}] ))", "7"),
    "arithmetic_command": ("if (( {v} > 1 )); then echo more; fi", "more"),
    "arithmetic_loop": ("for (( i=0; i<{v}; i++ )); do printf x; done", "xx"),
    "brackets": ("echo $[ {v} + 1 ]", "3"),
    "quoted_brackets": ('echo "$[ {v} + 1 ]"', "3"),
    "subscript_in_brackets": ("a=(5 6 7); echo $[ a[{v}] + 1 ]", "8"),
    "compared_left": ("[[ {v} -gt 1 ]] && echo more", "more"),
    "compared_right": ("[[ 1 -lt {v} ]] && echo more", "more"),
    "compared_double": ('[[ "{v}" -gt 1 ]] && echo more', "more"),
    "compared_single": ("[[ '{v}' -gt 1 ]] && echo more", "more"),
    "compared_in_a_group": ("[[ ! ( {v} -gt 3 ) ]] && echo less", "less"),
    "compared_on_a_line": ("[[ a == a &&\n{v} -gt 1\n]] && echo more", "more"),
    "subscript": ("a=(5 6 7); echo ${a[{v}]}", "7"),
    "quoted_subscript": ('a=(5 6 7); echo "${a[{v}]}"', "7"),
    "assigned_subscript": ("a=(5 6 7); a[{v}]=9; echo ${a[2]}", "9"),
    "assigned_spaced_subscript": ("a=(5 6 7); a[ {v} ]+=1; echo ${a[2]}", "71"),
    "compound_subscript": ("a=([{v}]=9); echo ${a[2]}", "9"),
    "offset": ("x=hello; echo ${x:{v}}", "llo"),
    "quoted_length": ('x=hello; echo "${x:0:{v}}"', "he"),
    "let": ("let x={v}+1; echo $x", "3"),
    "integer": ("declare -i x={v}; echo $x", "2"),
}


@pytest.mark.parametrize("place", list(EVALUATED))
def test_a_word_that_bash_evaluates_takes_a_number_only(tmp_path: Path, place: str) -> None:
    command, expected = EVALUATED[place]
    result, error = run(command, "bash", tmp_path, v="2")
    assert (result.outputs or {}).get("stdout") == expected, error
    for value in ("a[$(touch MARK)]", "payload"):
        prefix = "payload='a[$(touch MARK)]'; " if value == "payload" else ""
        result, error = run(prefix + command, "bash", tmp_path, v=value)
        assert not (tmp_path / "MARK").exists(), f"{value!r} ran a command"
        assert result.status == S.TERMINAL and "is not a number" in error, f"{value!r}: {error or result.outputs}"


@pytest.mark.parametrize(
    ("command", "value", "expected"),
    [
        pytest.param("[[ {v} == *x* && 1 -eq 1 ]] && echo has", "a x$(b)", "has", id="text_beside_a_comparison"),
        pytest.param("[[ $(wc -c <<< {v}) -eq 5 ]] && echo five", "$(x)", "five", id="argument_in_a_comparison"),
        pytest.param("[[ 1 -eq 1 ]]; echo {v} -eq 2", "$(x)", "$(x) -eq 2", id="after_a_comparison"),
        pytest.param("[[ {v} -gt 5 ]] || echo small", "", "small", id="empty_operand"),
        pytest.param("[ {v} = 5 ] || echo differs", "$(x)", "differs", id="single_bracket"),
        pytest.param("echo $[ 1 + 1 ] '{v}'", "it's $(x)", "2 it's $(x)", id="after_brackets"),
        pytest.param("echo x[{v}]y", "$(x)", "x[$(x)]y", id="brackets_in_a_word"),
        pytest.param("echo 'a[{v}]=1 [[ {v} -eq 1 ]]'", "$(x)", "a[$(x)]=1 [[ $(x) -eq 1 ]]", id="quoted_text"),
        pytest.param("cat <<EOF\n[[ {v} -eq 1 ]]\nEOF", "$(x)", "[[ $(x) -eq 1 ]]", id="heredoc"),
        pytest.param("declare -A m; m[{v}]=1; echo ${!m[@]}", "my key", "my key", id="associative_array"),
        pytest.param("x=1; [[ -v {v} ]] && echo set", "x", "set", id="name_of_a_variable"),
        pytest.param("echo let {v}", "$(x)", "let $(x)", id="the_word_let"),
    ],
)
def test_text_beside_shell_arithmetic_is_kept(tmp_path: Path, command: str, value: str, expected: str) -> None:
    result, error = run(command, "bash", tmp_path, v=value)
    assert (result.outputs or {}).get("stdout") == expected, error


@pytest.mark.parametrize(
    "command",
    ["declare -A m; m[{v}]=1; echo done", "declare -A m; echo ${m[{v}]}", "[[ -v {v} ]]; echo done"],
    ids=["written_key", "read_key", "name_of_a_variable"],
)
def test_a_key_with_a_substitution_is_refused(tmp_path: Path, command: str) -> None:
    result, error = run(command, "bash", tmp_path, v="a[$(touch MARK)]")
    assert not (tmp_path / "MARK").exists(), "the value ran as a command"
    assert result.status == S.TERMINAL and "holds a $ or a backquote" in error, error


def test_a_masked_value_is_not_logged_in_its_quoted_form(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    secret = "pa\"ss'wo$rd"
    with caplog.at_level(logging.DEBUG, logger="stabilize.tasks.shell"):
        result, error = run('printf "%s" "{token}"', "sh", tmp_path, token=secret, secrets=["token"])
    assert result.status == S.SUCCEEDED, error
    logged = [r.getMessage() for r in caplog.records if "executing" in r.getMessage()]
    assert logged and "***" in logged[0], logged
    assert "ss" not in logged[0] and "wo" not in logged[0], logged
