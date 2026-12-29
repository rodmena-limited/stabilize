"""Shell commands from ``shell_commands``, one on each line: the value of ``v``, a tab and the command.

The sign ``⏎`` stands for a line end. The commands in ``evaluated.txt`` run a command that the value hides when the
value is only quoted, and the test shows that first. Those in ``evaluated_with_more_programs.txt`` do the same with
programs that are not on each machine, and those in ``evaluated_with_shell.txt`` when ``SHELL`` is ``/bin/bash``.
``usual.txt`` holds commands that have to run with their values.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell_placeholders import fill
from tests.test_shell_evaluation import run as run_in
from tests.test_shell_reach import run, runs_unchecked

WORKER = {"PATH": "/opt/venv/bin:/usr/local/bin:/usr/bin:/bin", "HOME": "/home/app", "LANG": "C.UTF-8", "TZ": "UTC"}
WITH_SHELL = {**WORKER, "SHELL": "/bin/bash"}


def _cases(name: str) -> list[Any]:
    lines = (Path(__file__).parent / "shell_commands" / f"{name}.txt").read_text(encoding="utf-8").splitlines()
    found = [line.replace("⏎", "\n").partition("\t") for line in lines]
    return [pytest.param(command, value, id=f"line {at}") for at, (value, _, command) in enumerate(found, 1)]


@pytest.mark.parametrize(("command", "value"), _cases("evaluated"))
def test_a_hidden_command_does_not_run(command: str, value: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    ran = runs_unchecked(command, value, unchecked) or any(unchecked.rglob("MARK"))
    assert ran, "the hidden command does not run here, the case is empty"
    result, error = run(command, checked, v=value)
    assert not any(checked.rglob("MARK")), f"the value ran in {command!r}"
    assert result.status is S.TERMINAL and "{v}" in error, error


@pytest.mark.parametrize(
    "command",
    [
        "x={v}; (( x ))",
        "x={v}; let x",
        "x={v}; [[ x -eq 1 ]]",
        "x={v}; for ((i=x;i<1;i++)); do :; done",
        "declare -i y; y={v}",
        "x={v}; echo $((x)) ${y:x}",
        "export x={v}; bash <<< 'let x'",
        'echo {v} > f; x=$(cat f); test -v "$x"',
        "f() { (( $1 )); }; f {v} 2> e",
    ],
)
def test_a_line_that_goes_on_at_any_place_hides_nothing(command: str, tmp_path: Path) -> None:
    value = "a[$(touch MARK)]"
    assert runs_unchecked(command, value, tmp_path), "the hidden command does not run here, the case is empty"
    for at in range(len(command) + 1):
        if "{v}" in command[max(at - 2, 0) : at + 2]:
            continue
        path = tmp_path / str(at)
        path.mkdir()
        text = f"{command[:at]}\\\n{command[at:]}"
        run(text, path, v=value)
        assert not any(path.rglob("MARK")), f"the value ran in {text!r}"


@pytest.mark.parametrize(("command", "value"), _cases("evaluated_with_more_programs"))
def test_a_value_for_more_programs_is_refused(command: str, value: str, tmp_path: Path) -> None:
    result, error = run(command, tmp_path, v=value)
    assert result.status is S.TERMINAL and "{v}" in error, f"the value was taken in {command!r}: {error}"


@pytest.mark.parametrize(("command", "value"), _cases("evaluated_with_shell"))
def test_a_value_is_refused_when_the_worker_has_a_shell(command: str, value: str, tmp_path: Path) -> None:
    result, error = run_in(command, tmp_path, v=value, env={"SHELL": "/bin/bash"})
    assert result.status is S.TERMINAL and "{v}" in error, f"the value was taken in {command!r}: {error}"


@pytest.mark.parametrize("environment", [{}, WORKER, WITH_SHELL], ids=["bare", "worker", "with a shell"])
@pytest.mark.parametrize(("command", "value"), _cases("usual"))
def test_a_usual_command_takes_its_value(command: str, value: str, environment: dict[str, str]) -> None:
    assert fill(command, {"v": value}, "bash", environment)


def test_the_lists_are_not_empty() -> None:
    fewest = {
        "evaluated": 2500,
        "evaluated_with_more_programs": 1240,
        "evaluated_with_shell": 50,
        "usual": 570,
    }
    assert not [name for name, least in fewest.items() if len(_cases(name)) < least]


HIDDEN = "a[$(touch MARK)]"


@pytest.mark.parametrize(
    ("command", "value", "env"),
    [
        ("coproc :; k={v}; (( k ))", "x", {"x": HIDDEN}),
        ("coproc :; k={v}; k=${k^^}; (( k ))", "x", {"X": HIDDEN}),
        ("k={v}; (( k ))", "x", {"x": HIDDEN}),
        ("k={v}; (( k ))", "x", {"x": "y", "y": HIDDEN}),
        ("k={v}; (( k ))", "a[x]", {"x": HIDDEN}),
        ("k=pre_{v}; (( k ))", "x", {"pre_x": HIDDEN}),
        ("k={v}_z; (( k ))", "x", {"x_z": HIDDEN}),
        ("(( x{v} ))", "1", {"x1": HIDDEN}),
        ("k=$(rev <<< {v}); (( k ))", "ba", {"ab": HIDDEN}),
        ('k={v}; echo "${!k}" > f; (( $(cat f) ))', "x", {"x": HIDDEN}),
        ('k={v}; echo "${!k@P}"', "x", {"x": "$(touch MARK)"}),
        ("k={v}; declare -n r=$k; (( r ))", "x", {"x": HIDDEN}),
    ],
)
def test_a_value_cannot_name_a_command_in_the_environment(
    command: str, value: str, env: dict[str, str], tmp_path: Path
) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    run_in(command.replace("{v}", value), unchecked, env=env)
    assert (unchecked / "MARK").exists(), "the hidden command does not run here, the case is empty"
    result, error = run_in(command, checked, v=value, env=env)
    assert not (checked / "MARK").exists(), f"the value ran in {command!r}"
    assert result.status is S.TERMINAL and "{v}" in error, error
    result, error = run_in(command, checked, v=value, env=dict.fromkeys(env, "1"))
    assert "{v}" not in error, error
