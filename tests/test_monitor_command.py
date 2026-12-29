from __future__ import annotations

import contextlib
import fcntl
import os
import pty
import select
import struct
import subprocess
import sys
import termios
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult, Workflow
from stabilize.models.status import WorkflowStatus as S
from stabilize.monitor.data import MonitorDataFetcher, WorkflowView
from stabilize.monitor.display import interaction
from stabilize.persistence.factory import create_queue, create_repository
from stabilize.queue.messages import CancelWorkflow
from tests.flow_engine import Engine, by_ref, show, stage
from tests.mg_support import clean_env, output, scratch_database, stabilize

TERMINFO = "/etc/terminfo:/lib/terminfo:/usr/share/terminfo"


class Screen:
    """The monitor command in a pseudo-terminal of 24 lines and 120 columns."""

    def __init__(self, *args: str, term: str = "xterm-256color") -> None:
        self.text = ""
        self.fd, terminal = pty.openpty()
        fcntl.ioctl(terminal, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 120, 0, 0))
        self.process = subprocess.Popen(
            [sys.executable, "-m", "stabilize.cli.main", "monitor", *args],
            stdin=terminal,
            stdout=terminal,
            stderr=terminal,
            env=clean_env({"TERM": term, "TERMINFO_DIRS": TERMINFO, "ESCDELAY": "25"}),
            start_new_session=True,
        )
        os.close(terminal)

    def read(self, seconds: float, until: str | None = None) -> str:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if select.select([self.fd], [], [], 0.05)[0]:
                try:
                    self.text += os.read(self.fd, 65536).decode("utf-8", "replace")
                except OSError:
                    break
            if until is not None and until in self.text:
                break
        return self.text

    def press(self, keys: str, seconds: float = 0.5, until: str | None = None) -> str:
        with contextlib.suppress(OSError):
            os.write(self.fd, keys.encode())
        return self.read(seconds, until)

    def close(self) -> None:
        for _ in range(3):
            self.press("q", 0.5)
        deadline = time.monotonic() + 10
        while self.process.poll() is None and time.monotonic() < deadline:
            self.read(0.1)
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()
        os.close(self.fd)


@contextlib.contextmanager
def monitor(*args: str, term: str = "xterm-256color") -> Iterator[Screen]:
    screen = Screen(*args, term=term)
    try:
        yield screen
    finally:
        screen.close()


@pytest.fixture(params=["sqlite", "postgres"])
def url(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[str]:
    if request.param == "sqlite":
        yield f"sqlite:///{tmp_path / 'monitor.db'}"
        return
    with scratch_database(request.getfixturevalue("postgres_container"), "mgmoncmd") as found:
        applied = stabilize("mg-up", "--db-url", found)
        assert applied.returncode == 0, output(applied)
        yield found


def _parts(url: str, tenant: str = "") -> tuple[Any, Any]:
    store = create_repository(url, create_tables=url.startswith("sqlite"), tenant=tenant)
    queue = create_queue(url, tenant=tenant)
    if url.startswith("sqlite"):
        queue._create_table()
    return store, queue


class Waits(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.suspend()


def test_a_waiting_workflow_is_cancelled_from_the_monitor(url: str) -> None:
    store, queue = _parts(url)
    try:
        eng = Engine(store, queue, {"waits": Waits()})
        wf = eng.run([stage("approval", "waits")])
        assert by_ref(wf, "approval").status == S.SUSPENDED, show(wf, eng)
        with monitor("--db-url", url, "--refresh", "1") as screen:
            assert "approval" in screen.read(30, until="approval"), screen.text[-2000:]
            screen.press("kkkkk")
            screen.press("c", 20, until="Reason to cancel")
            screen.press("late")
            screen.press("\n", 20, until="Requested cancellation")
        wf = eng.drive(wf.id)
        assert wf.status == S.CANCELED, show(wf, eng)
        assert (wf.canceled_by, wf.cancellation_reason) == ("monitor", "late")
        assert by_ref(wf, "approval").status == S.CANCELED, show(wf, eng)
    finally:
        queue.close()
        store.close()


def test_the_monitor_opens_a_database_in_tenancy_mode(url: str) -> None:
    enabled = stabilize("mg-tenancy", "enable", "--db-url", url)
    assert enabled.returncode == 0, output(enabled)
    store, queue = _parts(url, tenant="acme")
    try:
        store.store(Workflow.create(application="invoicing", name="w", stages=[stage("a", "mark")]))
    finally:
        queue.close()
        store.close()
    for choice, shown in ((["--tenant", "acme"], "invoicing"), (["--all-tenants"], "invoicing")):
        with monitor("--db-url", url, "--refresh", "1", *choice) as screen:
            assert shown in screen.read(30, until=shown), screen.text[-2000:]
    with monitor("--db-url", url, "--refresh", "1", "--tenant", "globex") as screen:
        text = screen.read(30, until="No workflows found")
        assert "No workflows found" in text and "invoicing" not in text, text[-2000:]


@pytest.mark.parametrize("term", ["xterm", "xterm-256color", "screen", "tmux", "linux", "vt100"])
def test_the_monitor_opens_on_a_terminal_of_any_type(tmp_path: Path, term: str) -> None:
    url = f"sqlite:///{tmp_path / 'terminal.db'}"
    for part in _parts(url):
        part.close()
    with monitor("--db-url", url, "--refresh", "1", term=term) as screen:
        assert "No workflows found" in screen.read(30, until="No workflows found"), screen.text[-300:]


def test_the_monitor_refuses_a_tenant_in_single_tenant_mode(url: str) -> None:
    for part in _parts(url):
        part.close()
    refused = stabilize("monitor", "--db-url", url, "--tenant", "acme")
    assert refused.returncode == 1, output(refused)
    assert "Error: this schema is in single-tenant mode" in refused.stdout and "Traceback" not in output(refused)


@pytest.mark.parametrize(
    ("tenant", "watched", "every_tenant", "allowed"),
    [
        ("", "", False, True),
        ("", None, False, True),
        ("", None, True, True),
        ("acme", "acme", False, True),
        ("acme", None, False, True),
        ("all-tenants", None, True, False),
    ],
)
def test_actions_need_the_tenant_of_the_workflow(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, tenant: str, watched: str | None, every_tenant: bool, allowed: bool
) -> None:
    url = f"sqlite:///{tmp_path / 'actions.db'}"
    if tenant:
        assert stabilize("mg-tenancy", "enable", "--db-url", url).returncode == 0
    store, queue = _parts(url, tenant)
    shown: list[str] = []
    monkeypatch.setattr(interaction, "show_message", lambda _screen, message, color=0: shown.append(message))
    monkeypatch.setattr(interaction, "show_scrollable_modal", lambda _screen, title, _text: shown.append(title))
    monkeypatch.setattr(interaction, "get_input", lambda _screen, _prompt: "late")
    try:
        wf = Workflow.create(application="invoicing", name="w", stages=[stage("a", "mark")])
        store.store(wf)
        fetcher = MonitorDataFetcher(store, queue, tenant=watched, every_tenant=every_tenant)
        (view,) = fetcher.fetch().workflows
        assert isinstance(view, WorkflowView)
        item = {"type": "workflow", "data": view}
        interaction.handle_workflow_action(None, "cancel", item, fetcher)
        interaction.show_details(None, item, fetcher)
        message = queue.poll_one()
        assert isinstance(message, CancelWorkflow) == allowed, shown
        assert [wf.id in text for text in shown] == [allowed, allowed], shown
    finally:
        queue.close()
        store.close()
