from __future__ import annotations

import http.server
import json
import os
import socket
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from stabilize import DockerTask, HTTPTask, PythonTask, ShellTask, StageExecution, Task, TaskResult
from stabilize.llm import AgentLoopTask, LLMClient, LLMTask
from stabilize.models.status import WorkflowStatus as S
from tests.flow_engine import Engine, stage

ROOTS = "STABILIZE_TASK_FILE_ROOTS"
KEYS = ("OPENAI_BASE_URL", "OPENAI_API_KEY")


class Server(http.server.ThreadingHTTPServer):
    """Keeps the path and the headers of each request, and answers as a model or redirects."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), Answers)
        self.url = f"http://127.0.0.1:{self.server_port}"
        self.seen: list[tuple[str, dict[str, str]]] = []
        self.redirects_to = ""


class Answers(http.server.BaseHTTPRequestHandler):
    server: Server

    def _answer(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.seen.append((self.path, dict(self.headers)))
        elsewhere = self.server.redirects_to
        body = json.dumps({"choices": [{"message": {"content": "hello"}}]}).encode()
        self.send_response(302 if elsewhere and self.path != "/elsewhere" else 200)
        if elsewhere:
            self.send_header("Location", elsewhere)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = _answer  # noqa: N815

    def log_message(self, *_: Any) -> None:
        return


@pytest.fixture
def server() -> Iterator[Server]:
    one = Server()
    threading.Thread(target=one.serve_forever, daemon=True).start()
    yield one
    one.shutdown()
    one.server_close()


def alone(context: dict[str, Any]) -> StageExecution:
    return stage("s", "t", context=context)


def error_of(result: TaskResult) -> str:
    return str(result.context.get("error", ""))


@pytest.fixture
def docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[[], list[str]]:
    """Puts a program named docker first in PATH; returns the arguments of each build and run."""
    calls, directory = tmp_path / "calls", tmp_path / "bin"
    directory.mkdir()
    program = directory / "docker"
    program.write_text(f'#!/bin/sh\ncase "$1" in build|run) echo "$@" >> {calls};; esac\nexit 0\n')
    program.chmod(0o755)
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ['PATH']}")
    return lambda: calls.read_text().splitlines() if calls.exists() else []


@pytest.mark.parametrize("key", ["ca_cert", "client_cert", "client_key"])
def test_a_certificate_lies_in_the_directories_of_the_worker(
    key: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, server: Server
) -> None:
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    for directory in (tmp_path, allowed):
        (directory / "file.pem").write_text("no certificate")
    monkeypatch.setenv(ROOTS, str(allowed))
    asked = {"url": server.url, "allow_private_urls": True}
    outside = HTTPTask().execute(alone({**asked, key: str(tmp_path / "file.pem")}))
    assert ROOTS in error_of(outside) and f"'{key}'" in error_of(outside), outside
    assert server.seen == []
    assert HTTPTask().execute(alone(asked)).status is S.SUCCEEDED


@pytest.mark.parametrize("context", ["http://127.0.0.1:1/x.tar", "git@10.0.0.1:x.git", "me@10.0.0.1:x", "ssh://h/x"])
def test_docker_fetches_a_build_context_only_where_the_worker_allows_it(
    context: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, docker: Callable[[], list[str]]
) -> None:
    monkeypatch.setenv(ROOTS, str(tmp_path / "allowed"))
    asked = {"action": "build", "tag": "t", "context": context}
    refused = DockerTask().execute(alone(asked))
    assert "remote-build" in error_of(refused), f"{error_of(refused)} {docker()}"
    assert docker() == []

    monkeypatch.setenv("STABILIZE_TASK_DOCKER_ALLOW", "remote-build")
    assert DockerTask().execute(alone({**asked, "dockerfile": "sub/Dockerfile"})).status is S.SUCCEEDED
    assert docker() == [f"build -t t -f sub/Dockerfile {context}"]
    local_file = DockerTask().execute(alone({**asked, "dockerfile": str(tmp_path / "Dockerfile")}))
    assert ROOTS in error_of(local_file) and len(docker()) == 1


@pytest.mark.parametrize("key", ["context", "dockerfile"])
def test_docker_fetches_no_address_that_an_earlier_stage_names(
    key: str, repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch, docker: Callable[[], list[str]]
) -> None:
    monkeypatch.setenv("STABILIZE_TASK_DOCKER_ALLOW", "remote-build")
    address, own = "http://127.0.0.1:1/x", {"action": "build", "tag": "t", "context": "https://example.com/x.tar"}
    asked = {name: value for name, value in own.items() if name != key}
    engine = Engine(repository, queue, {"first": Names(**{key: address}), "docker": DockerTask()})
    refused = engine.run([stage("a", "first"), stage("b", "docker", {"a"}, context=asked)])
    assert docker() == [], "docker was asked for the address of an earlier stage"
    assert refused.status is S.TERMINAL
    assert "comes from an earlier stage" in str(refused.stage_by_ref_id("b").context)
    allowed = engine.run([stage("a", "first"), stage("b", "docker", {"a"}, context={**asked, key: address})])
    assert allowed.status is S.SUCCEEDED
    assert len(docker()) == 1 and address in docker()[0]


def test_docker_receives_the_path_that_was_checked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, docker: Callable[[], list[str]]
) -> None:
    real, link = tmp_path / "real", tmp_path / "link"
    real.mkdir()
    link.symlink_to(real)
    monkeypatch.setenv(ROOTS, str(tmp_path))
    asked = {"action": "build", "tag": "t", "context": str(link), "dockerfile": f"{link}/Dockerfile"}
    assert DockerTask().execute(alone(asked)).status is S.SUCCEEDED
    assert docker() == [f"build -t t -f {real}/Dockerfile {real}"]


class Names(Task):
    def __init__(self, **outputs: str) -> None:
        self.outputs = outputs

    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success(outputs=self.outputs)


def test_docker_gives_a_container_the_gpus_only_where_the_worker_allows_it(
    repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch, docker: Callable[[], list[str]]
) -> None:
    asked = {"action": "run", "image": "alpine", "command": "true"}
    refused = DockerTask().execute(alone({**asked, "gpus": "all"}))
    assert "with 'gpus' in STABILIZE_TASK_DOCKER_ALLOW" in error_of(refused), refused
    assert docker() == []

    monkeypatch.setenv("STABILIZE_TASK_DOCKER_ALLOW", "gpus")
    assert DockerTask().execute(alone({**asked, "gpus": "all"})).status is S.SUCCEEDED
    assert "--gpus all" in docker()[0]
    engine = Engine(repository, queue, {"names": Names(gpus="all"), "docker": DockerTask()})
    ended = engine.run([stage("first", "names"), stage("follows", "docker", {"first"}, context=asked)])
    assert ended.status is S.SUCCEEDED
    assert len(docker()) == 2 and "--gpus" not in docker()[1], docker()


def test_an_earlier_stage_does_not_choose_the_certificate(
    tmp_path: Path, repository: Any, queue: Any, server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ROOTS, str(tmp_path / "allowed"))
    names = Names(client_cert=str(tmp_path / "cert.pem"), client_key=str(tmp_path / "key.pem"))
    asked = {"url": server.url, "allow_private_urls": True}
    engine = Engine(repository, queue, {"names": names, "http": HTTPTask()})
    ended = engine.run(
        [stage("first", "names"), stage("follows", "http", {"first"}, context=asked)]
        + [stage("declares", "http", {"first"}, context={**asked, "client_cert": str(tmp_path / "own.pem")})]
    )
    assert {one.ref_id: one.status for one in ended.stages if one.ref_id != "first"} == {
        "follows": S.SUCCEEDED,
        "declares": S.TERMINAL,
    }
    assert len(server.seen) == 1


@pytest.mark.parametrize("kind", ["shell", "python"])
def test_an_earlier_stage_chooses_a_directory_only_where_the_worker_allows_it(
    kind: str, tmp_path: Path, repository: Any, queue: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    named, own = tmp_path / "named", tmp_path / "own"
    named.mkdir()
    own.mkdir()
    asked = {"command": "pwd", "script": "import os; RESULT = os.getcwd()"}
    asked = {key: value for key, value in asked.items() if (key == "command") == (kind == "shell")}
    registered = {"names": Names(cwd=str(named)), "shell": ShellTask(), "python": PythonTask()}

    def places(roots: Path) -> dict[str, tuple[Any, Any]]:
        monkeypatch.setenv(ROOTS, str(roots))
        ended = Engine(repository, queue, registered).run(
            [stage("first", "names"), stage("follows", kind, {"first"}, context=asked)]
            + [stage("declares", kind, {"first"}, context={**asked, "cwd": str(own)})]
        )
        output = "stdout" if kind == "shell" else "result"
        return {one.ref_id: (one.status, one.outputs.get(output)) for one in ended.stages if one.ref_id != "first"}

    assert places(tmp_path / "elsewhere")["follows"] == (S.TERMINAL, None)
    assert places(named) == {"follows": (S.SUCCEEDED, str(named)), "declares": (S.SUCCEEDED, str(own))}


@pytest.fixture
def no_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in KEYS:
        monkeypatch.delenv(name, raising=False)


@pytest.mark.usefixtures("no_keys")
def test_the_key_of_the_worker_goes_to_its_own_endpoint_only(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str | None]] = []

    def answer(self: LLMClient, url: str, _payload: Any) -> dict[str, Any]:
        sent.append((url, self.api_key))
        return {"choices": [{"message": {"content": "hello"}}]}

    monkeypatch.setattr(LLMClient, "_post", answer)
    monkeypatch.setenv("OPENAI_API_KEY", "worker")
    asked = {"model": "m", "prompt": "p"}
    provider, own, local = "https://api.openai.com/v1", "https://gateway.example/v1", "http://localhost:11434/v1"
    assert LLMTask().execute(alone({**asked, "base_url": provider})).status is S.SUCCEEDED
    refused = LLMTask().execute(alone({**asked, "base_url": local}))
    assert "STABILIZE_TASK_PRIVATE_HOSTS" in error_of(refused), refused

    monkeypatch.setenv("OPENAI_BASE_URL", own)
    for base_url in ({}, {"base_url": own}, {"base_url": provider}):
        assert LLMTask().execute(alone({**asked, **base_url})).status is S.SUCCEEDED
    ends = "/chat/completions"
    assert sent == [
        (provider + ends, "worker"),
        (own + ends, "worker"),
        (own + ends, "worker"),
        (provider + ends, None),
    ]


@pytest.mark.usefixtures("no_keys")
def test_the_client_speaks_one_format_and_names_what_to_set() -> None:
    with pytest.raises(ValueError, match="'api' is 'vendor'.*'base_url'.*/chat/completions"):
        LLMClient("m", api="vendor")
    ended = LLMTask().execute(alone({"model": "m", "prompt": "p", "api": "vendor"}))
    assert ended.status is S.TERMINAL and "'api' is 'vendor'" in error_of(ended)
    client = LLMClient("m", base_url="http://127.0.0.1:9/v1/", api_key="k")
    assert (client.base_url, client.api_key, client.api) == ("http://127.0.0.1:9/v1", "k", "openai")


@pytest.mark.usefixtures("no_keys")
def test_a_model_endpoint_that_redirects_is_not_followed(server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_BASE_URL", f"{server.url}/v1")
    asked = {"model": "m", "prompt": "p"}
    assert LLMTask().execute(alone(asked)).status is S.SUCCEEDED
    server.redirects_to = f"{server.url}/elsewhere"
    redirected = LLMTask().execute(alone(asked))
    assert [path for path, _ in server.seen] == ["/v1/chat/completions"] * 2, server.seen
    assert redirected.status is S.TERMINAL and "/elsewhere, which is not followed" in error_of(redirected)


@pytest.mark.usefixtures("no_keys")
def test_a_name_that_turns_to_a_private_address_ends_the_model_call(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    real, looked_up = socket.getaddrinfo, []

    def rebinding(host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
        if host != "model.example":
            return real(host, port, *args, **kwargs)
        looked_up.append(host)
        return real("93.184.216.34" if len(looked_up) == 1 else "127.0.0.1", port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", rebinding)
    port = server.url.rsplit(":", 1)[1]
    asked = alone({"model": "m", "prompt": "p", "base_url": f"http://model.example:{port}/v1"})
    ended = LLMTask().execute(asked)
    assert server.seen == [], "the request reached the private address"
    assert ended.status is S.TERMINAL and "127.0.0.1" in error_of(ended), error_of(ended)


def test_an_agent_without_a_prompt_ends_terminal() -> None:
    ended = AgentLoopTask(client=LLMClient("m", base_url="http://127.0.0.1:9", api_key="k")).execute(alone({}))
    assert ended.status is S.TERMINAL
    assert "AgentLoopTask needs 'prompt' or 'messages'" in error_of(ended)
