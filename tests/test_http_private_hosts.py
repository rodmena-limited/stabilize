"""HTTPTask reaches the private hosts that its worker names, and no other private address (#179)."""

from __future__ import annotations

import http.server
import socket
import threading
from collections.abc import Iterator
from typing import Any
from unittest import mock

import pytest

from stabilize.models import StageExecution
from stabilize.tasks.http.task import HTTPTask
from stabilize.tasks.worker_policy import WorkerPolicy

PUBLIC = "93.184.216.34"
RESOLVE = socket.getaddrinfo


class _Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:
        if self.path.startswith("/to/"):
            self.send_response(302)
            self.send_header("Location", f"http://{self.path.removeprefix('/to/')}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Length", "6")
        self.end_headers()
        self.wfile.write(b"inside")

    def log_message(self, *args: object) -> None:
        pass


@pytest.fixture()
def port() -> Iterator[int]:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server.server_address[1]
    server.shutdown()
    server.server_close()


def _get(url: str, hosts: tuple[str, ...] | None, **context: Any) -> tuple[Any, str]:
    task = HTTPTask() if hosts is None else HTTPTask(policy=WorkerPolicy(private_hosts=hosts))
    result = task.execute(StageExecution(ref_id="s", name="s", context={"url": url, "timeout": 5, **context}))
    return (result.outputs or {}).get("response_body"), str((result.context or {}).get("error"))


def _named(address: str, *names: str) -> Any:
    def resolve(host: Any, *args: Any, **kwargs: Any) -> Any:
        return RESOLVE(address if str(host).lower() in names else host, *args, **kwargs)

    return mock.patch("socket.getaddrinfo", side_effect=resolve)


@pytest.mark.parametrize("keep_alive", [False, True])
@pytest.mark.parametrize("retries", [0, 1])
@pytest.mark.parametrize("hosts", [("127.0.0.1",), ("127.0.0.0/8",), ("*",)])
def test_a_named_address_is_reached(port: int, hosts: tuple[str, ...], retries: int, keep_alive: bool) -> None:
    body, error = _get(f"http://127.0.0.1:{port}/", hosts, retries=retries, keep_alive=keep_alive)
    assert body == "inside", error


@pytest.mark.parametrize("keep_alive", [False, True])
@pytest.mark.parametrize("hosts", [None, (), ("10.0.0.0/8",), ("127.0.0.2",), ("*.internal",)])
def test_an_address_that_is_not_named_is_refused(port: int, hosts: tuple[str, ...] | None, keep_alive: bool) -> None:
    body, error = _get(f"http://127.0.0.1:{port}/", hosts, keep_alive=keep_alive)
    assert body is None
    assert "SSRF blocked" in error


@pytest.mark.parametrize("keep_alive", [False, True])
def test_a_name_is_trusted_whatever_its_address_is(port: int, keep_alive: bool) -> None:
    with _named("127.0.0.1", "probe.internal", "probe.example"):
        body, error = _get(f"http://Probe.INTERNAL:{port}/", ("*.internal",), keep_alive=keep_alive)
        assert body == "inside", error
        body, error = _get(f"http://probe.example:{port}/", ("*.internal",), keep_alive=keep_alive)
    assert body is None
    assert "SSRF blocked" in error


def test_the_connected_address_is_checked_for_a_name_that_is_not_listed(port: int) -> None:
    asked: list[str] = []

    def rebinding(host: Any, *args: Any, **kwargs: Any) -> Any:
        if host != "rebind.example":
            return RESOLVE(host, *args, **kwargs)
        asked.append(host)
        return RESOLVE("127.0.0.1" if len(asked) > 2 else PUBLIC, *args, **kwargs)

    for hosts, reached in ((("10.0.0.0/8",), False), (("127.0.0.0/8",), True)):
        asked.clear()
        with mock.patch("socket.getaddrinfo", side_effect=rebinding):
            body, error = _get(f"http://rebind.example:{port}/", hosts)
        assert len(asked) == 3, asked
        assert (body == "inside") is reached, error
        assert ("connected to blocked address" in error) is not reached, error


def test_a_redirect_follows_the_same_list(port: int) -> None:
    body, error = _get(f"http://127.0.0.1:{port}/to/127.0.0.1:{port}/", ("127.0.0.1",))
    assert body == "inside", error
    for target in (f"127.0.0.2:{port}/", "169.254.169.254/latest/", "10.0.0.1/"):
        body, error = _get(f"http://127.0.0.1:{port}/to/{target}", ("127.0.0.1",))
        assert body is None
        assert "SSRF blocked" in error, target


def test_the_environment_of_the_worker_opens_nothing(port: int, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_TASK_PRIVATE_HOSTS", "127.0.0.1")
    body, error = _get(f"http://127.0.0.1:{port}/", None)
    assert body is None
    assert "SSRF blocked" in error

    task = HTTPTask(policy=WorkerPolicy.from_env())
    stage = StageExecution(ref_id="s", name="s", context={"url": f"http://127.0.0.1:{port}/", "timeout": 5})
    assert (task.execute(stage).outputs or {}).get("response_body") == "inside"


def test_a_kept_connection_serves_only_tasks_with_the_same_list(port: int) -> None:
    with _named("127.0.0.1", "kept.example"):
        body, error = _get(f"http://kept.example:{port}/", ("kept.example",), keep_alive=True)
    assert body == "inside", error
    with _named(PUBLIC, "kept.example"):
        body, error = _get(f"http://kept.example:{port}/", None, keep_alive=True, timeout=1)
    assert body is None, error


def test_a_stage_cannot_name_hosts(port: int) -> None:
    body, error = _get(f"http://127.0.0.1:{port}/", None, private_hosts=["127.0.0.1"], policy={"private_hosts": ["*"]})
    assert body is None
    assert "SSRF blocked" in error


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://127.0.0.1/x", "http:///nothing"])
def test_other_schemes_stay_refused(url: str) -> None:
    body, error = _get(url, ("*",))
    assert body is None
    assert "SSRF blocked" in error or "hostname" in error
