"""keep_alive leaves a limited number of idle connections open, over all hosts, and closes the old ones."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from stabilize import HTTPTask
from stabilize.models.stage import StageExecution
from stabilize.models.status import WorkflowStatus
from stabilize.tasks.http import kept

LIMIT = 64


class Answers(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


class ManyHosts(ThreadingHTTPServer):
    """Listens on every loopback address, so that 127.0.0.1 to 127.0.0.254 are different hosts to a client."""

    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("0.0.0.0", 0), Answers)
        self._count = threading.Lock()
        self.open = self.accepted = 0

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        with self._count:
            self.open += 1
            self.accepted += 1
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self._count:
                self.open -= 1

    def settled(self) -> int:
        """The connections that are open once that number has not changed for 0.3 s."""
        seen, since = self.open, time.monotonic()
        deadline = since + 5
        while time.monotonic() < deadline and time.monotonic() - since < 0.3:
            time.sleep(0.02)
            if self.open != seen:
                seen, since = self.open, time.monotonic()
        return seen


@pytest.fixture
def hosts() -> Iterator[ManyHosts]:
    server = ManyHosts()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    kept.POOL.clear()
    yield server
    kept.POOL.clear()
    server.shutdown()
    server.server_close()


def _call(server: ManyHosts, host: int) -> None:
    url = f"http://127.0.0.{host}:{server.server_address[1]}/"
    context = {"url": url, "allow_private_urls": True, "retries": 0, "keep_alive": True}
    result = HTTPTask().execute(StageExecution(ref_id="call", type="http", name="call", context=context))
    assert result.status == WorkflowStatus.SUCCEEDED, result.context


def test_idle_connections_have_a_limit_over_all_hosts(hosts: ManyHosts) -> None:
    for host in range(1, LIMIT + 1):
        _call(hosts, host)
    assert hosts.settled() == LIMIT
    for host in range(LIMIT + 1, LIMIT + 11):
        _call(hosts, host)
    still_open = hosts.settled()
    assert still_open == LIMIT, f"{still_open} connections stay open after calls to {LIMIT + 10} hosts"
    accepted = hosts.accepted
    _call(hosts, LIMIT + 10)
    assert hosts.accepted == accepted, "the newest connection was not kept"
    _call(hosts, 1)
    assert hosts.accepted == accepted + 1, "the oldest connection was not the one that was closed"


def test_an_old_connection_is_closed_when_another_host_is_called(
    hosts: ManyHosts, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kept, "MAX_IDLE_SECONDS", 0.5)
    for host in (1, 2, 3):
        _call(hosts, host)
    assert hosts.settled() == 3
    time.sleep(0.6)
    _call(hosts, 9)
    still_open = hosts.settled()
    assert still_open == 1, f"{still_open} connections stay open, 3 of them idle for longer than the limit"
