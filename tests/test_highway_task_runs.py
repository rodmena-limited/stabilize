from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus as S
from stabilize.resilience.process_executor import ProcessIsolatedTaskExecutor
from stabilize.tasks.highway import HighwayTask
from tests.flow_engine import Engine, by_ref, show, stage


class Highway:
    """A Highway API on a local port: one run for each idempotency key, completed at its first poll."""

    def __init__(self) -> None:
        self.runs: dict[str, str] = {}
        self.inputs: list[dict[str, Any]] = []
        self.faults: dict[str, list[str]] = {"POST": [], "GET": []}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _answer(self, body: dict[str, Any]) -> None:
                fault = outer.faults[self.command].pop(0) if outer.faults[self.command] else ""
                raw = json.dumps(body).encode()
                if fault == "dropped":
                    self.close_connection = True
                    return
                self.send_response(int(fault) if fault.isdigit() else 200)
                self.send_header("Content-Length", str(len(raw) + (100 if fault == "cut" else 0)))
                self.end_headers()
                self.wfile.write(raw)
                self.close_connection = fault == "cut"

            def do_POST(self) -> None:
                sent = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                outer.inputs.append(sent["inputs"])
                key = self.headers["X-Idempotency-Key"]
                self._answer({"data": {"workflow_run_id": outer.runs.setdefault(key, f"run-{len(outer.runs) + 1}")}})

            def do_GET(self) -> None:
                self._answer({"data": {"state": "completed", "result": self.path.rsplit("/", 1)[1]}})

            def log_message(self, *a: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def context(self, **definition: Any) -> dict[str, Any]:
        return {
            "highway_api_endpoint": f"http://127.0.0.1:{self.server.server_port}",
            "highway_api_key": "k",
            "highway_poll_interval_seconds": 0.05,
            "highway_workflow_definition": {"name": "w", **definition},
        }


def attached(context: dict[str, Any]) -> tuple[Workflow, StageExecution]:
    s = stage("hw", "hw", context=context)
    s.tasks[0].start_time = 1
    return Workflow.create(application="repro", name="repro", stages=[s]), s


@pytest.fixture
def highway(monkeypatch: pytest.MonkeyPatch) -> Iterator[Highway]:
    monkeypatch.setenv("STABILIZE_TASK_PRIVATE_HOSTS", "127.0.0.1")
    api = Highway()
    yield api
    api.server.shutdown()
    api.server.server_close()


def test_a_second_pass_submits_a_second_highway_run(repository: Any, queue: Any, highway: Highway) -> None:
    results: list[Any] = []

    class Again(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            results.append(s.context.get("highway_result"))
            return TaskResult.jump_to("hw") if len(results) == 1 else TaskResult.success()

    eng = Engine(repository, queue, {"hw": HighwayTask(), "again": Again()})
    wf = eng.run([stage("hw", "hw", context=highway.context()), stage("again", "again", needs={"hw"})], idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert len(highway.runs) == 2 and results == ["run-1", "run-2"], f"{highway.runs} {results}"


def test_two_highway_stages_in_a_row_submit_two_runs(repository: Any, queue: Any, highway: Highway) -> None:
    eng = Engine(repository, queue, {"hw": HighwayTask()})
    stages = [
        stage("first", "hw", context=highway.context(step=1)),
        stage("second", "hw", {"first"}, context=highway.context(step=2)),
    ]
    wf = eng.run(stages, idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    got = [by_ref(wf, ref).outputs.get("highway_result") for ref in ("first", "second")]
    assert len(highway.runs) == 2 and got == ["run-1", "run-2"], f"{highway.runs} {got}"


def test_the_inputs_of_a_run_are_mapped_from_the_stages_before_it(
    repository: Any, queue: Any, highway: Highway
) -> None:
    class Fetch(Task):
        def execute(self, s: StageExecution) -> TaskResult:
            return TaskResult.success(outputs={"body_json": {"artifact_id": "a-7"}, "size": 3})

    mappings = {
        "artifact": "body_json.artifact_id",
        "size": "size",
        "own": "region",
        "absent": "body_json.nothing.here",
    }
    context = highway.context() | {
        "highway_inputs": {"kept": 1, "size": 0},
        "highway_input_mappings": mappings,
        "region": "eu",
    }
    eng = Engine(repository, queue, {"fetch": Fetch(), "hw": HighwayTask()})
    wf = eng.run([stage("fetch", "fetch"), stage("hw", "hw", needs={"fetch"}, context=context)], idle=4)
    assert wf.status == S.SUCCEEDED, show(wf, eng)
    assert highway.inputs == [{"kept": 1, "size": 3, "artifact": "a-7", "own": "eu"}]


@pytest.mark.parametrize("fault", ["429", "408", "503", "dropped", "cut"])
@pytest.mark.parametrize("method", ["POST", "GET"])
def test_a_passing_fault_of_highway_does_not_end_the_task(highway: Highway, method: str, fault: str) -> None:
    highway.faults[method].append(fault)
    wf, s = attached(highway.context())
    if method == "GET":
        s.context.update(HighwayTask().execute(s).context)
        assert s.context["highway_run_id"] == "run-1"
    result = HighwayTask().execute(s)
    assert not highway.faults[method], "the fault was not served"
    assert result.status == S.RUNNING, f"{wf.id} {result.status.name}: {result.context}"


@pytest.mark.parametrize("method", ["POST", "GET"])
def test_a_refusal_of_highway_ends_the_task(highway: Highway, method: str) -> None:
    highway.faults[method].append("403")
    wf, s = attached(highway.context())
    if method == "GET":
        s.context.update(HighwayTask().execute(s).context)
    result = HighwayTask().execute(s)
    assert not highway.faults[method], "the fault was not served"
    assert result.status == S.TERMINAL, f"{wf.id} {result.status.name}: {result.context}"


@pytest.mark.parametrize("generation", [0, 1])
def test_the_idempotency_key_follows_the_pass(highway: Highway, generation: int) -> None:
    wf, s = attached(highway.context())
    s.tasks[0].status = S.RUNNING
    HighwayTask().execute(s)
    s.tasks[0].generation = generation
    HighwayTask().execute(s)
    assert len(highway.runs) == 1 + generation, f"{wf.id}: {len(highway.runs)} runs at generation {generation}"


def test_a_stage_planned_by_0_40_0_polls_the_run_it_submits(highway: Highway) -> None:
    context = highway.context() | {"highway_run_id": "run-of-an-ancestor"}
    wf, s = attached(context | {"_declared_values": {}, "_hydrated_keys": ["highway_run_id"]})
    s.context.update(HighwayTask().execute(s).context)
    assert s.context["highway_run_id"] == "run-1", f"{wf.id} {s.context}"
    result = HighwayTask().execute(s)
    assert result.status == S.SUCCEEDED and result.outputs["highway_result"] == "run-1", f"{result}"


def test_a_run_named_by_the_stage_is_polled_without_a_submission(highway: Highway) -> None:
    wf, s = attached(highway.context() | {"highway_run_id": "run-of-mine"})
    result = HighwayTask().execute(s)
    assert result.outputs["highway_result"] == "run-of-mine" and not highway.runs, f"{wf.id} {result}"


def test_highway_runs_in_an_isolated_process(highway: Highway) -> None:
    executor = ProcessIsolatedTaskExecutor(timeout_seconds=60)
    wf, s = attached(highway.context())
    s.tasks[0].generation = 1
    s.context.update(executor.execute(HighwayTask(), s).context)
    assert list(highway.runs) == [s.context["highway_idempotency_key"]], f"{wf.id} {highway.runs}"
    assert s.context["highway_idempotency_key"].endswith("-g1")
    result = executor.execute(HighwayTask(), s)
    assert result.status == S.SUCCEEDED and result.outputs["highway_result"] == "run-1", f"{result}"
