"""Compares what commands print with what the check of ``ShellTask`` says about their output.

    AUDIT_ALLOW_DESTRUCTIVE=1 python compare.py KIND PART PARTS

KIND is ``builtins``, ``programs``, ``characters``, ``state``, ``values``, ``hidden``, ``silent`` or ``latest``. The
commands run without a check, and some of them send signals or change files. The script starts only in a container or in
a process namespace of its own.
The variable ``SECONDS_MAX`` ends the run early, ``EVERY`` takes only each n-th command, and ``ONLY`` is a pattern for
the commands to take. ``FIRST`` is the number of the command to begin with.
"""

from __future__ import annotations

import contextlib
import os
import random
import re
import resource
import signal
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from typing import Any

from commands import VALUE, Case, cases
from stabilize.tasks import shell_evaluation, shell_flow
from stabilize.tasks.shell_held import ALL_NAMES, NOTHING, Held
from stabilize.tasks.shell_placeholders import PlaceholderError, fill

ENVIRONMENT = {
    "PATH": "/usr/local/bin:/usr/bin:/bin",
    "LC_ALL": "C.UTF-8",
    "LANG": "C.UTF-8",
    "HOME": "/nonexistent",
    **{f"{one}_proxy": "http://127.0.0.1:1" for one in ("http", "https", "ftp", "all")},
}
WORD = re.compile(r"[A-Za-z_]\w*", re.ASCII)
DRAWN = re.compile(r"w\d+")
CAN_HOLD_THE_VALUE = {"_", "BASH_COMMAND", "BASH_ARGV", "BASH_EXECUTION_STRING"}
VARIABLES = (
    "; for q__ in $(compgen -v); do case $q__ in "
    "q__|r__|BASH_ARGV|BASH_ALIASES|_|BASH_COMMAND|BASH_LINENO|LINENO) continue;; esac; declare -n r__=$q__; "
    'printf %s "${r__[*]}" > @/v.$q__; printf %s "${!r__[*]}" > @/k.$q__; unset -n r__; done'
)
flows: list[Any] = []


class KeptFlow(shell_flow.Flow):
    """The flow that the check makes, kept so that its result can be read."""

    def __init__(self, *arguments: Any, **options: Any) -> None:
        super().__init__(*arguments, **options)
        flows.append(self)


def is_closed_off() -> bool:
    """Whether the first process is not the one of a whole machine, so that a signal cannot reach other programs."""
    return Path("/proc/1/comm").read_text().strip() not in ("systemd", "init")


def difference(held: Held, text: str) -> str:
    """What *text* holds that the check does not know, or an empty text."""
    if re.search(r"MARK|touch", text) and not held.keys:
        return "the value"
    if held.keys or not held.names.isdisjoint(ALL_NAMES):
        return ""
    left = set(WORD.findall(text)) - held.names
    if held.open:
        left = {one for one in left if one in CAN_HOLD_THE_VALUE or DRAWN.fullmatch(one)}
    left = {one for one in left if not any(re.match(rf"{re.escape(name)}\d", one) for name in held.names)}
    return f"names {sorted(left)[:5]}" if left else ""


def _limit() -> None:
    resource.setrlimit(resource.RLIMIT_AS, (400 << 20, 400 << 20))
    resource.setrlimit(resource.RLIMIT_FSIZE, (2 << 20, 2 << 20))
    resource.setrlimit(resource.RLIMIT_CPU, (3, 3))


def _run(script: str, directory: str) -> bool:
    process = subprocess.Popen(
        ["bash", "-c", script],
        cwd=directory,
        env=ENVIRONMENT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        preexec_fn=_limit,
    )
    try:
        process.wait(4)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        return False
    return True


def compare(case: Case, kind: str, counts: Counter[str], found: dict[str, list[str]]) -> None:
    flows.clear()
    try:
        fill(case.text, {"v": VALUE}, "bash", dict(ENVIRONMENT))
    except PlaceholderError as error:
        if "could not follow" in str(error):
            counts["not followed"] += 1
            return
    if not flows:
        counts["no flow"] += 1
        return
    flow = flows[-1]
    with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as results:
        Path(directory, "word").write_text(f"{case.outside}\n")
        script = case.text.replace("{v}", "'" + VALUE + "'")
        script += VARIABLES.replace("@", results) if kind == "state" else ""
        script += "".join(f'; printf %s "${name}" > {results}/v.{name}' for name in case.names)
        if not _run(script, directory):
            counts["slow"] += 1
            return
        texts = {path.name: path.read_text(errors="replace") for path in Path(results).iterdir()}
    counts["compared"] += bool(texts)
    counts["ended early"] += not texts
    for name, text in texts.items():
        sort, _, variable = name.partition(".")
        if name == "k.BASH_CMDS":
            continue
        if sort == "k":
            held = flow.keys(variable) if flow.has_text_keys() else NOTHING
        else:
            held = flow.variable(variable) if kind == "state" else flow.variables.get(variable, NOTHING)
        wrong = difference(held, text)
        if wrong:
            counts["different"] += 1
            found.setdefault(case.main.split()[0], []).append(f"{case.main[:90]} | {name} | {wrong} | {text[:60]!r}")


def main() -> int:
    kind, part, parts = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    if os.environ.get("AUDIT_ALLOW_DESTRUCTIVE") != "1" or not is_closed_off():
        print("refused: set AUDIT_ALLOW_DESTRUCTIVE=1 and start this in a container or a process namespace of its own")
        return 2
    only, first = re.compile(os.environ.get("ONLY", "")), int(os.environ.get("FIRST", "0"))
    every, seconds = int(os.environ.get("EVERY", "1")), float(os.environ.get("SECONDS_MAX", "3000"))
    shell_evaluation.Flow = KeptFlow  # type: ignore[misc]
    counts: Counter[str] = Counter()
    found: dict[str, list[str]] = {}
    began, is_complete = time.monotonic(), True
    for at, case in enumerate(cases(kind, random.Random(part))):
        if at < first or kind != "latest" and at % parts != part or (at // parts) % every or not only.search(case.main):
            continue
        if time.monotonic() - began > seconds:
            is_complete = False
            break
        counts["asked"] += 1
        compare(case, kind, counts, found)
    for name, lines in sorted(found.items()):
        print(f"DIFFERENT {name}: {len(lines)}")
        print("\n".join(f"  {line}" for line in lines[:8]))
    state = "complete" if is_complete else f"stopped at case {at}"
    print(f"{kind} {part + 1} of {parts}, {state}: {dict(counts)} in {time.monotonic() - began:.0f} s")
    refused = counts["not followed"]
    is_vacuous = counts["compared"] + refused < counts["asked"] / 2 or counts["compared"] < counts["asked"] / 10
    if is_vacuous:
        print("FAIL: too few of the commands gave a text to compare")
    if not is_complete and kind != "latest":
        print("FAIL: the time ended before the last command")
    return int(bool(found) or is_vacuous or (not is_complete and kind != "latest"))


if __name__ == "__main__":
    sys.exit(main())
