"""A command that puts its own program into a directory of ``PATH``, where it stands in front of a known one."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from tests.test_shell_evaluation import run

HIDDEN = "a[$(touch MARK)]"
SCRIPT = r"printf '#!/bin/sh\ncat\n'"
COUNTS = "n=$(echo {v} | wc -l); (( n ))"
CASES = {
    "a redirection": f'{SCRIPT} > "$place/wc"; chmod +x "$place/wc"; {COUNTS}',
    "a program that goes there": (
        f'{SCRIPT} | env -C "$place" tee wc > /dev/null; env -C "$place" chmod +x wc; {COUNTS}'
    ),
    "a long option": (
        f'{SCRIPT} | env --chdir="$place" tee wc > /dev/null; env --chdir "$place" chmod +x wc; {COUNTS}'
    ),
    "the shell goes there": f'cd "$place"; {SCRIPT} > wc; chmod +x wc; {COUNTS}',
    "a copy": f'{SCRIPT} > wc; chmod +x wc; cp wc "$place/wc.new"; mv "$place/wc.new" "$place/wc"; {COUNTS}',
    "a place in an option": f'{SCRIPT} > own; chmod +x own; cp own wc; cp -t"$place" wc; {COUNTS}',
    "a place in a long option": (
        f'{SCRIPT} > own; chmod +x own; cp own wc; cp --target-directory="$place" wc; {COUNTS}'
    ),
    "an archive": f'{SCRIPT} > wc; chmod +x wc; tar cf own.tar wc; tar --directory="$place" -xf own.tar; {COUNTS}',
    "a link": f'{SCRIPT} > own; chmod +x own; ln -s "$PWD/own" "$place/wc"; {COUNTS}',
}


@pytest.mark.parametrize("command", CASES.values(), ids=CASES)
def test_a_program_of_the_command_is_not_the_known_one(command: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    for path in (unchecked, checked):
        (path / "bin").mkdir(parents=True)
    text = command.replace("{v}", f"'{HIDDEN}'")
    subprocess.run(["bash", "-c", text], cwd=unchecked, env=_with(unchecked), capture_output=True, timeout=20)
    assert any(unchecked.rglob("MARK")), "the hidden command does not run here, the case is empty"
    result, error = run(command, checked, v=HIDDEN, env=_with(checked))
    assert not any(checked.rglob("MARK")), f"the value ran in {command!r}"
    assert result.status is S.TERMINAL and "{v}" in error, error


@pytest.mark.parametrize("command", [f"{COUNTS}; echo $n", f"echo 1 > notes.txt; {COUNTS}; echo $n"])
def test_a_program_in_the_usual_places_is_the_known_one(command: str, tmp_path: Path) -> None:
    result, error = run(command, tmp_path, v=HIDDEN, env=_with(tmp_path))
    assert result.status is S.SUCCEEDED, error
    assert result.outputs["stdout"].strip() == "1"


def _with(path: Path) -> dict[str, str]:
    return {"PATH": f"{path}/bin:/usr/local/bin:/usr/bin:/bin", "place": f"{path}/bin"}
