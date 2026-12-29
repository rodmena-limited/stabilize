"""Run the probes of audit 01 under one interpreter and compare each printed result with a register.

Usage:
  PYTHON=.old/bin/python STABILIZE_CLI=.old/bin/stabilize python audit_01_check.py --column published
  PYTHON=.venv/bin/python STABILIZE_CLI=.venv/bin/stabilize python audit_01_check.py --column checkout

Register: expect/audit_01*.register, one line for each result id:
  id|result on published 0.41.0|result on this checkout|text the FAIL line on 0.41.0 has to contain
A result of RACE stands for PASS or FAIL: the probe races threads, and the order is not the same in each run.
A row with PASS in both columns can have a text as well. A FAIL line that ends with it says that the machine was too
slow for the check, and the script runs again, three times at most.

Exit code 0 when every id prints the registered result and no unregistered id appears.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROBES = HERE / "audit_01"
REGISTERS = "audit_01*.register"
LINE = re.compile(r"^\[(PASS|FAIL)\] ([A-Za-z0-9-]+): (.*)$")


def read_register() -> dict[str, tuple[str, str, str]]:
    entries = {}
    lines = [line for file in sorted((HERE / "expect").glob(REGISTERS)) for line in file.read_text().splitlines()]
    for line in lines:
        if not line.strip():
            continue
        fid, published, checkout, marker = line.split("|", 3)
        entries[fid] = (published, checkout, marker)
    if not entries:
        sys.exit(f"expect/{REGISTERS} lists no result")
    return entries


def run_script(python: str, script: Path) -> dict[str, tuple[str, str]]:
    seen: dict[str, tuple[str, str]] = {}
    print(f"=== {script.name}", flush=True)
    done = subprocess.run([python, str(script)], capture_output=True, text=True, timeout=900, check=False)
    print(done.stdout, flush=True)
    if done.returncode not in (0, 1) or "Summary:" not in done.stdout:
        print(done.stderr[-6000:], flush=True)
        seen[script.name] = ("CRASH", f"exit {done.returncode}")
    for line in done.stdout.splitlines():
        match = LINE.match(line)
        if match:
            seen[match.group(2)] = (match.group(1), match.group(3))
    return seen


def too_slow(seen: dict[str, tuple[str, str]], register: dict[str, tuple[str, str, str]]) -> list[str]:
    slow = {fid: text for fid, (*columns, text) in register.items() if columns == ["PASS", "PASS"] and text}
    return [fid for fid, (got, detail) in seen.items() if got == "FAIL" and fid in slow and detail.endswith(slow[fid])]


def run_probes(python: str, register: dict[str, tuple[str, str, str]]) -> dict[str, tuple[str, str]]:
    seen: dict[str, tuple[str, str]] = {}
    for script in sorted(PROBES.glob("probe_*.py")):
        for _ in range(3):
            results = run_script(python, script)
            slow = too_slow(results, register)
            if not slow:
                break
            print(f"the machine was too slow for {', '.join(slow)}", flush=True)
        seen |= results
    return seen


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--column", choices=("published", "checkout"), required=True)
    column = parser.parse_args().column
    register = read_register()
    seen = run_probes(os.environ["PYTHON"], register)
    bad = []
    for fid, (published, checkout, marker) in register.items():
        want = published if column == "published" else checkout
        got, detail = seen.pop(fid, ("ABSENT", ""))
        if got != want and not (want == "RACE" and got in {"PASS", "FAIL"}):
            bad.append(f"{fid}: registered {want}, printed {got} {detail}")
        elif column == "published" and got == "FAIL" and marker not in detail:
            bad.append(f"{fid}: FAIL without the registered text {marker!r}: {detail}")
    bad += [f"{fid}: not in the register, printed {got} {detail}" for fid, (got, detail) in seen.items()]
    for line in bad:
        print(f"MISMATCH {line}")
    print(f"{len(register)} registered results, {len(bad)} mismatch(es) in column {column}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
