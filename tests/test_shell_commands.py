"""Shell commands from ``shell_commands``, one on each line: the value of ``v``, a tab and the command.

The sign ``⏎`` stands for a line end. The commands in ``evaluated.txt`` run a command that the value hides when the
value is only quoted, and the test shows that first. Those in ``evaluated_with_more_programs.txt`` do the same with
programs that are not on each machine. ``usual.txt`` holds commands that have to run with their values.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell_placeholders import PlaceholderError, fill
from tests.test_shell_reach import run, runs_unchecked

WORKER = {"PATH": "/opt/venv/bin:/usr/local/bin:/usr/bin:/bin", "HOME": "/home/app", "LANG": "C.UTF-8", "TZ": "UTC"}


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


@pytest.mark.parametrize(("command", "value"), _cases("evaluated_with_more_programs"))
def test_a_value_for_more_programs_is_refused(command: str, value: str) -> None:
    with pytest.raises(PlaceholderError):
        fill(command, {"v": value}, "bash", WORKER)


@pytest.mark.parametrize("environment", [{}, WORKER], ids=["bare", "worker"])
@pytest.mark.parametrize(("command", "value"), _cases("usual"))
def test_a_usual_command_takes_its_value(command: str, value: str, environment: dict[str, str]) -> None:
    assert fill(command, {"v": value}, "bash", environment)


def test_the_lists_are_not_empty() -> None:
    assert [len(_cases(name)) for name in ("evaluated", "evaluated_with_more_programs", "usual")] >= [600, 40, 160]
