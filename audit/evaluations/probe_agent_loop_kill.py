#!/usr/bin/env python3
"""Claim: when a worker is killed during an agent loop, the next worker repeats the interrupted call and no other.

For each tool call of a loop and for each model call after it, a worker process is killed with SIGKILL while that
call runs. A second worker then finishes the workflow. The calls are counted in files outside the engine.

The cases run at the same time, each in its own directory. It kills only the processes it started.
STABILIZE_SRC names the source to run against (default: this checkout).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = os.environ.get("STABILIZE_SRC", str(ROOT / "src"))
TOOLS = [["a", "b"], ["c"], ["d", "e"]]
ITEMS = [item for turn in TOOLS for item in turn]
POINTS = [f"tool:{item}" for item in ITEMS] + [f"model:{n}" for n in range(len(TOOLS) + 1)]

WORKER = r'''
import json, os, sys, time
from datetime import timedelta
from pathlib import Path
from stabilize import QueueProcessor, SqliteQueue, SqliteWorkflowStore, TaskRegistry
from stabilize.llm import AgentLoopTask, ChatResponse, ToolRegistry, tool
from stabilize.queue.processor.config import QueueProcessorConfig

folder, hold_at, turns = Path(sys.argv[1]), sys.argv[2], json.loads(sys.argv[3])

def note(what):
    with open(folder / "calls", "a") as f:
        f.write(what + "\n"); f.flush(); os.fsync(f.fileno())
    if what == hold_at:
        (folder / "held").touch()
        time.sleep(120)

@tool
def act(item: str) -> str:
    """Act on an item."""
    note(f"tool:{item}")
    return item.upper()

class Model:
    model = "scripted"
    def chat(self, messages, tools=None, temperature=None, **kw):
        turn = sum(1 for m in messages if m.role == "assistant")
        note(f"model:{turn}")
        if turn < len(turns):
            return ChatResponse(content="", tool_calls=[
                {"id": f"c{turn}{n}", "function": {"name": "act", "arguments": {"item": i}}}
                for n, i in enumerate(turns[turn])])
        return ChatResponse(content=" ".join(m.content for m in messages if m.role == "tool"))

url = f"sqlite:///{folder / 'db'}"
registry = TaskRegistry()
registry.register("agent", AgentLoopTask(client=Model(), tools=ToolRegistry().add(act)))
store = SqliteWorkflowStore(url)
processor = QueueProcessor(SqliteQueue(url, lock_duration=timedelta(seconds=2)), store=store, task_registry=registry,
                           config=QueueProcessorConfig(poll_frequency_ms=20, max_workers=2))
processor.start()
ends = time.monotonic() + 45
while time.monotonic() < ends and not store.retrieve(sys.argv[4]).status.is_complete:
    time.sleep(0.1)
processor.stop(wait=False)
os._exit(0)
'''

SUBMIT = r'''
import sys
from stabilize import Orchestrator, SqliteQueue, SqliteWorkflowStore, StageExecution, TaskExecution, Workflow
url = f"sqlite:///{sys.argv[1]}/db"
store = SqliteWorkflowStore(url, create_tables=True)
queue = SqliteQueue(url)
queue._create_table()
flow = Workflow.create("probe", "loop", [StageExecution(ref_id="a", type="agent", name="a", context={"prompt": "go"},
    tasks=[TaskExecution.create("t", "agent", True, True)])])
store.store(flow)
Orchestrator(queue).start(flow)
print(flow.id)
'''

SHOW = r'''
import json, sys
from stabilize import SqliteWorkflowStore
flow = SqliteWorkflowStore(f"sqlite:///{sys.argv[1]}/db").retrieve(sys.argv[2])
print(json.dumps({"status": flow.status.name, "answer": flow.stages[0].outputs.get("answer"),
                  "keys": [k for k in flow.stages[0].context if k == "_agent_loop"]}))
'''


def python(code: str, *args: str) -> list[str]:
    return [sys.executable, "-c", code, *args]


def case(point: str) -> tuple[bool, str]:
    env = {**os.environ, "PYTHONPATH": SRC}
    with tempfile.TemporaryDirectory(prefix="agent-loop-kill-") as folder:
        flow = subprocess.run(python(SUBMIT, folder), env=env, capture_output=True, text=True, check=True).stdout.strip()
        turns = json.dumps(TOOLS)
        first = subprocess.Popen(python(WORKER, folder, point, turns, flow), env=env, stderr=subprocess.DEVNULL)
        try:
            ends = time.monotonic() + 40
            while not Path(folder, "held").exists():
                if time.monotonic() > ends:
                    return False, f"{point}: the first worker never reached it"
                time.sleep(0.05)
        finally:
            first.send_signal(signal.SIGKILL)
            first.wait()
        subprocess.run(
            python(WORKER, folder, "never", turns, flow), env=env, stderr=subprocess.DEVNULL, timeout=80, check=True
        )
        shown = subprocess.run(python(SHOW, folder, flow), env=env, capture_output=True, text=True, check=True).stdout
        end = json.loads(shown)
        calls = Path(folder, "calls").read_text().split()
    all_points = {*(f"tool:{i}" for i in ITEMS), *(f"model:{n}" for n in range(len(TOOLS) + 1))}
    wrong = {p: calls.count(p) for p in sorted(all_points) if calls.count(p) != (2 if p == point else 1)}
    good = not wrong and end == {"status": "SUCCEEDED", "answer": "A B C D E", "keys": []}
    return good, f"{point}: {end} calls that ran another number of times than expected: {wrong or 'none'}"


def main() -> int:
    began = time.monotonic()
    with ThreadPoolExecutor(int(os.environ.get("PROBE_WIDTH", "3"))) as pool:
        results = list(pool.map(case, POINTS))
    for good, text in results:
        print(f"[{'PASS' if good else 'FAIL'}] {text}", flush=True)
    failed = sum(not good for good, _ in results)
    print(f"{len(results) - failed} of {len(results)} kill points passed in {time.monotonic() - began:.0f} s")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
