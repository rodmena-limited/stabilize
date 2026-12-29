"""PostgreSQL clusters and a PgBouncer that a probe starts and stops, as the user postgres when it runs as root.

unpack_pgbouncer.sh prints a directory with two commands for a CI job that may not install packages:
``pgbouncer-plain`` is the binary with its libraries, and ``pgbouncer`` runs it as postgres and ignores
``search_path`` as versions before 1.26 do.
"""

from __future__ import annotations

import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = os.geteuid() == 0
FOLDERS: list[Path] = []


def run(*command: str, check: bool = True) -> str:
    """Run a command as the owner of the servers and return what it printed."""
    done = subprocess.run(
        command,
        cwd="/",
        user="postgres" if ROOT else None,
        group="postgres" if ROOT else None,
        capture_output=True,
        text=True,
    )
    if check and done.returncode != 0:
        raise RuntimeError(f"{' '.join(command)} exited {done.returncode}: {(done.stdout + done.stderr)[-600:]}")
    return done.stdout


def server_tool(name: str) -> str:
    found = shutil.which(name)
    if found:
        return found
    versions = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), key=lambda p: int(p.parts[4]))
    if not versions:
        raise RuntimeError(f"{name} is not installed")
    return str(versions[-1])


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def owned_folder(parent: str) -> Path:
    folder = Path(tempfile.mkdtemp(prefix="stabilize-ops-", dir=parent))
    if ROOT:
        shutil.chown(folder, "postgres", "postgres")
    FOLDERS.append(folder)
    return folder


def remove_folders() -> None:
    while FOLDERS:
        run("rm", "-rf", str(FOLDERS.pop()), check=False)


class Cluster:
    """One PostgreSQL server under *folder*. Its log of changes is kept in *wal_folder*."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.data = str(folder / "data")
        self.port = free_port()

    def init(self, wal_folder: Path | None = None) -> Cluster:
        extra = [f"--waldir={wal_folder / 'wal'}"] if wal_folder else []
        run(
            server_tool("initdb"), "-D", self.data, "-U", "postgres", "-A", "trust", "--wal-segsize=1", "-N", *extra
        )
        return self

    def copy_of(self, other: Cluster) -> Cluster:
        run(
            server_tool("pg_basebackup"),
            *("-D", self.data, "-d", other.url(), "-R", "-X", "stream", "-c", "fast"),
        )
        return self

    def start(self) -> Cluster:
        options = (
            f"-p {self.port} -c listen_addresses=127.0.0.1 -c unix_socket_directories={self.folder} "
            "-c fsync=off -c max_wal_size=16MB -c min_wal_size=2MB -c shared_buffers=16MB "
            "-c dynamic_shared_memory_type=mmap"
        )
        log = str(self.folder / "server.log")
        run(server_tool("pg_ctl"), "-D", self.data, "-l", log, "-o", options, "-w", "start")
        return self

    def promote(self) -> None:
        run(server_tool("pg_ctl"), "-D", self.data, "-w", "promote")

    def stop(self) -> None:
        run(server_tool("pg_ctl"), "-D", self.data, "-m", "immediate", "-w", "stop", check=False)

    def url(self, database: str = "postgres") -> str:
        return f"postgresql://postgres@127.0.0.1:{self.port}/{database}"

    def sql(self, statement: str, database: str = "postgres") -> Any:
        import psycopg

        with psycopg.connect(self.url(database), autocommit=True) as conn:
            cur = conn.execute(statement)
            return cur.fetchall() if cur.description else None


class PgBouncer:
    """A pooler in transaction mode in front of *cluster*."""

    def __init__(self, folder: Path, cluster: Cluster, ignored: str = "") -> None:
        self.port = free_port()
        self._pid_file = str(folder / f"pgb-{self.port}.pid")
        users = folder / "users.txt"
        ini = folder / f"pgb-{self.port}.ini"
        text = "\n".join(
            [
                "[databases]",
                f"* = host=127.0.0.1 port={cluster.port}",
                "[pgbouncer]",
                "listen_addr = 127.0.0.1",
                f"listen_port = {self.port}",
                "unix_socket_dir =",
                "auth_type = trust",
                f"auth_file = {users}",
                "pool_mode = transaction",
                "default_pool_size = 5",
                "max_client_conn = 100",
                "max_prepared_statements = 200",
                "server_reset_query_always = 1",
                *([f"ignore_startup_parameters = {ignored}"] if ignored else []),
                f"logfile = {folder / 'pgb.log'}",
                f"pidfile = {self._pid_file}",
                "",
            ]
        )
        for file, content in ((users, '"postgres" ""\n'), (ini, text)):
            run("sh", "-c", 'printf "%s" "$1" > "$2"', "sh", content, str(file))
        binary = shutil.which("pgbouncer-plain") or shutil.which("pgbouncer") or "/usr/sbin/pgbouncer"
        run(binary, "-d", str(ini))
        deadline = time.monotonic() + 10
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise RuntimeError("pgbouncer does not listen") from None
                time.sleep(0.05)

    def signal(self, number: signal.Signals) -> None:
        pid = run("cat", self._pid_file).strip()
        run("sh", "-c", f"kill -{int(number)} {int(pid)}")

    def stop(self) -> None:
        self.signal(signal.SIGKILL)

    def url(self, database: str) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.port}/{database}"
