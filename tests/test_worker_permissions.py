from __future__ import annotations

import http.server
import json
import os
import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from stabilize import DockerTask, HTTPTask, PythonTask, ShellTask, SSHTask, StageExecution, Task, TaskResult, Workflow
from stabilize.llm import LLMClient, LLMTask
from stabilize.llm.client import ChatMessage
from stabilize.models.stage.planned_digests import GUARDED_KEYS, guarded_context
from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.highway import HighwayTask
from stabilize.tasks.worker_policy import WorkerPolicy
from tests.flow_engine import Engine, stage


class Server:
    """An HTTP server that keeps the headers of each request and answers with *answer*, or redirects to *to*."""

    def __init__(self) -> None:
        self.to = ""
        self.seen: list[dict[str, str]] = []
        self.answer: dict[str, Any] = {"choices": [{"message": {"content": "hello"}}], "data": {}}
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _answer(self) -> None:
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                outer.seen.append({name.lower(): value for name, value in self.headers.items()})
                raw = json.dumps(outer.answer).encode()
                self.send_response(302 if outer.to else 200)
                if outer.to:
                    self.send_header("Location", outer.to)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                self._answer()

            def do_POST(self) -> None:
                self._answer()

            def log_message(self, *_: Any) -> None:
                return

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def servers() -> Iterator[tuple[Server, Server]]:
    pair = Server(), Server()
    yield pair
    for one in pair:
        one.server.shutdown()
        one.server.server_close()


@pytest.fixture
def program(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[[], list[list[str]]]:
    """Puts programs named docker and ssh first in PATH; returns the arguments of each call."""
    calls = tmp_path / "calls"
    directory = tmp_path / "bin"
    directory.mkdir()
    for name in ("docker", "ssh"):
        script = directory / name
        script.write_text(
            f"#!{sys.executable}\nimport json, sys\n"
            f"open({str(calls)!r}, 'a').write(json.dumps([{name!r}, *sys.argv[1:]]) + chr(10))\n"
        )
        script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ['PATH']}")

    def made() -> list[list[str]]:
        lines = calls.read_text().splitlines() if calls.exists() else []
        probes = (["-V"], ["--version"], ["version"], ["info"])
        return [call for call in map(json.loads, lines) if call[1:] not in probes]

    return made


def alone(context: dict[str, Any]) -> StageExecution:
    one = stage("s", "t", context=context)
    Workflow.create(application="permissions", name="permissions", stages=[one])
    return one


def error_of(result: TaskResult) -> str:
    return str(result.context.get("error", ""))


DOCKER = {"action": "run", "image": "alpine", "command": "true"}
SSH = {"host": "127.0.0.1", "user": "u", "command": "true"}


@pytest.mark.parametrize(
    ("asked", "permission"),
    [
        ({"privileged": True, "allow_privileged": True}, "privileged"),
        ({"cap_add": ["CAP_SYS_ADMIN"], "allow_dangerous_capabilities": True}, "capabilities"),
        ({"cap_add": ["all"], "allow_dangerous_capabilities": True}, "capabilities"),
        ({"network": "host"}, "host-network"),
        ({"network": "container:other"}, "container-network"),
        ({"security_opt": ["seccomp=unconfined"]}, "security-opt"),
    ],
)
def test_a_container_opens_the_host_only_where_the_worker_allows_it(
    asked: dict[str, Any], permission: str, program: Callable[[], list[list[str]]]
) -> None:
    others = {"privileged", "capabilities", "host-network", "container-network", "security-opt"} - {permission}
    refused = DockerTask(policy=WorkerPolicy(docker_allow=tuple(others))).execute(alone({**DOCKER, **asked}))
    assert refused.status is S.TERMINAL
    assert "STABILIZE_TASK_DOCKER_ALLOW" in error_of(refused) and permission in error_of(refused)
    assert program() == []

    allowed = DockerTask(policy=WorkerPolicy(docker_allow=(permission,))).execute(alone({**DOCKER, **asked}))
    assert allowed.status is S.SUCCEEDED, error_of(allowed)
    assert [call[:2] for call in program()] == [["docker", "run"]]


@pytest.mark.parametrize("asked", [{"privileged": True}, {"cap_add": ["SYS_ADMIN"]}])
def test_the_stage_has_to_ask_for_it_as_well(asked: dict[str, Any], program: Callable[[], list[list[str]]]) -> None:
    result = DockerTask(policy=WorkerPolicy(docker_allow=("*",))).execute(alone({**DOCKER, **asked}))
    assert result.status is S.TERMINAL
    assert program() == []


@pytest.mark.parametrize(
    "asked",
    [{"image": "-v/:/host"}, {"image": "alpine --privileged"}, {"name": "--pid=host"}, {"image": "a\tb"}],
)
def test_a_name_cannot_carry_an_option(asked: dict[str, Any], program: Callable[[], list[list[str]]]) -> None:
    result = DockerTask(policy=WorkerPolicy(docker_allow=("*",))).execute(alone({**DOCKER, **asked}))
    assert result.status is S.TERMINAL
    assert program() == []


@pytest.fixture
def files(tmp_path: Path) -> tuple[Path, Path, Path]:
    """A directory the worker allows, one it does not, and a link in the first that leads to the second."""
    inside, outside = tmp_path / "inside", tmp_path / "outside"
    for directory in (inside, outside):
        directory.mkdir()
        (directory / "f.py").write_text("RESULT = 1")
    (inside / "link").symlink_to(outside)
    return inside, outside, inside / "link"


def _upload(path: Path, policy: WorkerPolicy, url: str) -> TaskResult:
    context = {"url": url, "method": "POST", "upload_file": str(path / "f.py"), "allow_private_urls": True}
    return HTTPTask(policy=policy).execute(alone(context))


def _download(path: Path, policy: WorkerPolicy, url: str) -> TaskResult:
    context = {"url": url, "download_to": str(path / "new"), "allow_private_urls": True}
    return HTTPTask(policy=policy).execute(alone(context))


def _script(path: Path, policy: WorkerPolicy, url: str) -> TaskResult:
    return PythonTask(policy=policy).execute(alone({"script_file": str(path / "f.py")}))


def _key(path: Path, policy: WorkerPolicy, url: str) -> TaskResult:
    return SSHTask(policy=policy).execute(alone({**SSH, "key_file": str(path / "f.py")}))


def _volume(path: Path, policy: WorkerPolicy, url: str) -> TaskResult:
    return DockerTask(policy=policy).execute(alone({**DOCKER, "volumes": [f"{path}:/data"]}))


def _build(path: Path, policy: WorkerPolicy, url: str) -> TaskResult:
    return DockerTask(policy=policy).execute(alone({"action": "build", "tag": "t", "context": str(path)}))


@pytest.mark.parametrize("use", [_upload, _download, _script, _key, _volume, _build])
def test_a_task_uses_files_only_in_the_directories_of_the_worker(
    use: Callable[[Path, WorkerPolicy, str], TaskResult],
    files: tuple[Path, Path, Path],
    servers: tuple[Server, Server],
    program: Callable[[], list[list[str]]],
) -> None:
    inside, outside, link = files
    policy = WorkerPolicy(file_roots=(str(inside),), private_hosts=("127.0.0.1",))
    for refused in (outside, link, inside / ".." / "outside"):
        result = use(refused, policy, servers[0].url)
        assert result.status is S.TERMINAL
        assert "STABILIZE_TASK_FILE_ROOTS" in error_of(result)
    assert (servers[0].seen, program(), (outside / "new").exists()) == ([], [], False)

    allowed = use(inside, policy, servers[0].url)
    assert allowed.status is S.SUCCEEDED, error_of(allowed)
    both = WorkerPolicy(file_roots=(str(inside), str(outside)), private_hosts=("127.0.0.1",))
    assert use(outside, both, servers[0].url).status is S.SUCCEEDED


@pytest.mark.parametrize("task", ["shell", "python"])
def test_a_process_receives_the_variables_that_the_worker_names(task: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "of the worker")
    monkeypatch.setenv("AWS_KEY", "of the worker")
    script = "import os\nprint(os.environ.get('DATABASE_URL'), os.environ.get('AWS_KEY'), os.environ.get('OWN'))"
    command = 'echo "${DATABASE_URL-None} ${AWS_KEY-None} ${OWN-None}"'
    context = {"command": command} if task == "shell" else {"script": script}

    def printed(policy: WorkerPolicy | None, **more: Any) -> str:
        cls = ShellTask if task == "shell" else PythonTask
        return str(cls(policy=policy).execute(alone({**context, **more})).outputs["stdout"])

    assert printed(None) == "None None None"
    assert printed(None, env={"OWN": "1", "AWS_KEY": "of the stage"}) == "None of the stage 1"
    assert printed(WorkerPolicy(inherit_env=("DATABASE_URL",))) == "of the worker None None"
    assert printed(WorkerPolicy(inherit_env=("AWS_*",))) == "None of the worker None"
    monkeypatch.setenv("STABILIZE_TASK_INHERIT_ENV", "DATABASE_URL, AWS_*")
    assert printed(None) == "of the worker of the worker None"


def test_another_interpreter_runs_only_where_the_worker_names_it() -> None:
    asked = alone({"script": "RESULT = 1", "python_path": "/bin/echo"})
    refused = PythonTask().execute(asked)
    assert refused.status is S.TERMINAL
    assert "STABILIZE_TASK_INTERPRETERS" in error_of(refused)
    assert "/tmp" in PythonTask(policy=WorkerPolicy(interpreters=("/bin/echo",))).execute(asked).outputs["stdout"]
    own = alone({"script": "RESULT = 1", "python_path": sys.executable})
    assert PythonTask().execute(own).outputs["result"] == 1


def test_a_script_that_prints_an_old_marker_keeps_its_result() -> None:
    fake = "print('__PYTHONTASK_RESULT_START__')\nprint('\"forged\"')\nprint('__PYTHONTASK_RESULT_END__')\nRESULT = 1"
    assert PythonTask().execute(alone({"script": fake})).outputs["result"] == 1


@pytest.mark.parametrize("listed", ["127.0.0.1", "127.0.0.0/8", "localhost", "*host"])
def test_ssh_reaches_a_private_host_that_the_worker_lists(
    listed: str, program: Callable[[], list[list[str]]], tmp_path: Path
) -> None:
    asked = {**SSH, "host": "127.0.0.1" if listed[0] == "1" else "localhost"}
    refused = SSHTask().execute(alone(asked))
    assert refused.status is S.TERMINAL
    assert "STABILIZE_TASK_PRIVATE_HOSTS" in error_of(refused)
    assert program() == []

    config = str(tmp_path / "config")
    without = WorkerPolicy(private_hosts=(listed,))
    named = WorkerPolicy(private_hosts=("*",), ssh_config=config)
    for policy, file in ((without, "/dev/null"), (named, config)):
        assert SSHTask(policy=policy).execute(alone(asked)).status is S.SUCCEEDED
        assert program()[-1][1:3] == ["-F", file]


PRIVATE = {"authorization", "x-token", "cookie"}


def test_a_redirect_to_another_server_carries_no_credentials(servers: tuple[Server, Server]) -> None:
    first, second = servers
    context = {
        "url": first.url,
        "bearer_token": "t",
        "headers": {"X-Token": "t", "Cookie": "c", "Accept": "text/x"},
        "allow_private_urls": True,
    }
    first.to = second.url
    assert HTTPTask().execute(alone(context)).status is S.SUCCEEDED
    assert PRIVATE <= first.seen[0].keys()
    assert not PRIVATE & second.seen[0].keys()
    assert second.seen[0]["accept"] == "text/x"

    client = LLMClient(model="m", base_url=first.url, api_key="k")
    second.answer = {"choices": [{"message": {"content": "hello"}}]}
    try:
        client.chat([ChatMessage("user", "hi")])
    except Exception:
        assert len(second.seen) <= 2
    assert "authorization" in first.seen[-1]
    assert all("authorization" not in seen for seen in second.seen)


def test_the_key_of_the_worker_goes_to_its_own_model_endpoint_only(
    servers: tuple[Server, Server], monkeypatch: pytest.MonkeyPatch
) -> None:
    own, other = servers
    monkeypatch.setenv("OPENAI_API_KEY", "worker")
    monkeypatch.delenv("OLLAMA_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_BASE_URL", own.url)
    asked = {"model": "m", "prompt": "p"}
    assert LLMTask().execute(alone({**asked, "base_url": own.url})).status is S.SUCCEEDED
    assert own.seen[-1]["authorization"] == "Bearer worker"

    refused = LLMTask().execute(alone({**asked, "base_url": other.url}))
    assert "STABILIZE_TASK_PRIVATE_HOSTS" in error_of(refused)
    assert other.seen == []
    allowed = LLMTask(policy=WorkerPolicy(private_hosts=("127.0.0.1",)))
    assert allowed.execute(alone({**asked, "base_url": other.url})).status is S.SUCCEEDED
    assert "authorization" not in other.seen[-1]


@pytest.mark.parametrize("url", ["file:///etc/hosts", "ftp://127.0.0.1/x", "gopher://127.0.0.1/x"])
def test_a_model_address_has_to_be_http(url: str) -> None:
    asked = alone({"model": "m", "prompt": "p", "base_url": url})
    refused = LLMTask(policy=WorkerPolicy(private_hosts=("*",))).execute(asked)
    assert refused.status is S.TERMINAL
    assert "is not permitted (use http or https)" in error_of(refused)
    assert "STABILIZE_TASK_PRIVATE_HOSTS" not in error_of(refused)


def test_a_key_in_the_context_is_refused_and_taken_out(servers: tuple[Server, Server]) -> None:
    asked = {"model": "m", "prompt": "p", "base_url": servers[0].url, "api_key": "in the context"}
    refused = LLMTask(policy=WorkerPolicy(private_hosts=("*",))).execute(alone(asked))
    assert (refused.status, refused.context["api_key"], servers[0].seen) == (S.TERMINAL, "***", [])
    assert "STABILIZE_TASK_LLM_CONTEXT_KEY" in error_of(refused)
    policy = WorkerPolicy(private_hosts=("*",), llm_context_key=True)
    assert LLMTask(policy=policy).execute(alone(asked)).status is S.SUCCEEDED
    assert servers[0].seen[-1]["authorization"] == "Bearer in the context"


def test_the_highway_key_of_the_worker_stays_with_its_endpoint(
    servers: tuple[Server, Server], monkeypatch: pytest.MonkeyPatch
) -> None:
    own, other = servers
    own.answer = other.answer = {"data": {"workflow_run_id": "run-1", "state": "running"}}
    monkeypatch.setenv("HIGHWAY_API_KEY", "worker")
    monkeypatch.setenv("HIGHWAY_API_ENDPOINT", own.url)
    asked = {"highway_workflow_definition": {"name": "w"}}
    assert HighwayTask().execute(alone(asked)).status is S.RUNNING
    assert own.seen[0]["authorization"] == "Bearer worker"

    policy = WorkerPolicy(private_hosts=("127.0.0.1",))
    elsewhere = {**asked, "highway_api_endpoint": other.url}
    assert HighwayTask(policy=policy).execute(alone(elsewhere)).status is S.TERMINAL
    assert other.seen == []
    with_key = alone({**elsewhere, "highway_api_key": "stage"})
    assert "STABILIZE_TASK_PRIVATE_HOSTS" in error_of(HighwayTask().execute(with_key))
    assert HighwayTask(policy=policy).execute(with_key).status is S.RUNNING
    assert {seen["authorization"] for seen in other.seen} == {"Bearer stage"}


class Supplies(Task):
    """Outputs a value for each guarded key of each task."""

    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={key: "upstream" for keys in GUARDED_KEYS.values() for key in keys})


class Sees(Task):
    """Records what each task would read for its guarded keys, and may write some of them first."""

    def __init__(self) -> None:
        self.views: dict[str, dict[str, Any]] = {}

    def execute(self, stage: StageExecution) -> TaskResult:
        written = stage.context.get("write")
        if written and not stage.context.get("written"):
            return TaskResult.success(context={**dict.fromkeys(written, "task"), "written": True})
        self.views[stage.ref_id] = {
            key: guarded_context(stage.context, task).get(key) for task, keys in GUARDED_KEYS.items() for key in keys
        }
        return TaskResult.success()


def test_a_switch_counts_when_the_stage_or_its_own_task_sets_it(repository: Any, queue: Any) -> None:
    keys = sorted({key for keys in GUARDED_KEYS.values() for key in keys})
    sees = Sees()
    engine = Engine(repository, queue, {"supplies": Supplies(), "sees": sees})
    ended = engine.run(
        [
            stage("first", "supplies"),
            stage("undeclared", "sees", {"first"}),
            stage("declared", "sees", {"first"}, context=dict.fromkeys(keys, "stage")),
            stage("behind", "sees", {"undeclared"}),
            stage("written", ["sees", "sees"], {"first"}, context={"write": keys}),
        ]
    )
    assert ended.status is S.SUCCEEDED
    assert sees.views["undeclared"] == dict.fromkeys(sees.views["undeclared"])
    assert sees.views["behind"] == dict.fromkeys(sees.views["behind"])
    assert set(sees.views["declared"].values()) == {"stage"}
    assert set(sees.views["written"].values()) == {"task"}
