"""What the built-in tasks of a worker may use: variables, files, programs, hosts and Docker options.

A task takes its policy from its constructor, or from the environment of the worker when it runs.
The context of a stage does not change it.
"""

from __future__ import annotations

import ipaddress
import os
import shutil
import sys
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import TYPE_CHECKING, Any

from stabilize.tasks.addresses import addresses_of, is_blocked, normalize_address
from stabilize.tasks.interface import Task

if TYPE_CHECKING:
    from collections.abc import Mapping

    from stabilize.tasks.addresses import Address

INHERIT_ENV = "STABILIZE_TASK_INHERIT_ENV"
FILE_ROOTS = "STABILIZE_TASK_FILE_ROOTS"
INTERPRETERS = "STABILIZE_TASK_INTERPRETERS"
PRIVATE_HOSTS = "STABILIZE_TASK_PRIVATE_HOSTS"
DOCKER_ALLOW = "STABILIZE_TASK_DOCKER_ALLOW"
SSH_CONFIG = "STABILIZE_TASK_SSH_CONFIG"
LLM_CONTEXT_KEY = "STABILIZE_TASK_LLM_CONTEXT_KEY"

ALWAYS_INHERITED = (
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TERM",
    "LANG",
    "LANGUAGE",
    "LC_*",
    "TZ",
    "TMPDIR",
    "VIRTUAL_ENV",
    "PYTHONPATH",
    "PYTHONHOME",
    "PYTHONUTF8",
    "PYTHONIOENCODING",
    "LD_LIBRARY_PATH",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
)
EVERYTHING = "*"


class NotAllowedError(ValueError):
    """The worker does not allow what the stage asks for. The text names the key and the setting."""


def _names(variable: str, separator: str = ",") -> tuple[str, ...]:
    entries = os.environ.get(variable, "").split(separator)
    return tuple(entry.strip() for entry in entries if entry.strip())


@dataclass(frozen=True)
class WorkerPolicy:
    """The permissions of a worker.

    Attributes:
        inherit_env: Names of further variables that a child process receives; ``PREFIX_*`` and ``*`` match
        file_roots: Directories whose files a task may read, write or mount. Without one it is the
            working directory of the worker, unless that is ``/``
        interpreters: Programs that ``PythonTask`` may run besides the interpreter of the worker, or ``*``
        private_hosts: Names (``*.internal`` matches), addresses and networks that ``SSHTask`` and a
            ``base_url`` of a stage may reach although they are private, or ``*``. ``HTTPTask`` uses the
            hosts of a policy given to its constructor, and none from the environment
        docker_allow: Any of ``privileged``, ``capabilities``, ``host-network``, ``container-network``,
            ``security-opt``, ``gpus`` and ``remote-build``, or ``*``
        ssh_config: The configuration file for ``ssh``. Without one it reads none
        llm_context_key: Whether ``LLMTask`` takes an ``api_key`` from the stage context
    """

    inherit_env: tuple[str, ...] = ()
    file_roots: tuple[str, ...] = ()
    interpreters: tuple[str, ...] = ()
    private_hosts: tuple[str, ...] = ()
    docker_allow: tuple[str, ...] = ()
    ssh_config: str | None = None
    llm_context_key: bool = False

    @classmethod
    def from_env(cls) -> WorkerPolicy:
        """The policy that the ``STABILIZE_TASK_*`` variables of this process describe."""
        return cls(
            inherit_env=_names(INHERIT_ENV),
            file_roots=_names(FILE_ROOTS, os.pathsep),
            interpreters=_names(INTERPRETERS, os.pathsep),
            private_hosts=_names(PRIVATE_HOSTS),
            docker_allow=_names(DOCKER_ALLOW),
            ssh_config=os.environ.get(SSH_CONFIG) or None,
            llm_context_key=os.environ.get(LLM_CONTEXT_KEY, "").strip().lower() in ("1", "true", "yes", "on"),
        )

    def inherits(self, name: str) -> bool:
        """Whether a child process receives the variable *name* of the worker."""
        return any(fnmatchcase(name, pattern) for pattern in (*ALWAYS_INHERITED, *self.inherit_env))

    def child_env(self, own: Mapping[str, Any]) -> dict[str, str]:
        """The environment of a child process: what it inherits from the worker, and the task's *own* variables."""
        env = {name: value for name, value in os.environ.items() if self.inherits(name)}
        env.update({str(name): str(value) for name, value in own.items()})
        return env

    def allowed_file(self, key: str, value: str) -> str:
        """The path that *value* resolves to, with every symbolic link followed.

        Raises:
            NotAllowedError: The path lies outside the file roots
        """
        resolved = _resolved(value)
        roots = [_resolved(root) for root in self.file_roots] or _working_directory()
        if any(resolved.is_relative_to(root) for root in roots):
            return str(resolved)
        named = ", ".join(str(root) for root in roots) or "none"
        raise NotAllowedError(
            f"'{key}' names {value}, which lies outside the directories this worker allows ({named}). "
            f"The worker sets them in {FILE_ROOTS}."
        )

    def allowed_interpreter(self, value: str) -> str:
        """The program that ``PythonTask`` runs for *value*.

        Raises:
            NotAllowedError: It is neither the interpreter of the worker nor one that the worker allows
        """
        if value == sys.executable or EVERYTHING in self.interpreters:
            return value
        program = _program(value)
        if program in [_program(entry) for entry in (sys.executable, *self.interpreters) if entry]:
            return program
        raise NotAllowedError(
            f"'python_path' names {value}, and this worker runs {sys.executable} only. "
            f"The worker allows other interpreters in {INTERPRETERS}."
        )

    def allows_docker(self, option: str) -> bool:
        return option in self.docker_allow or EVERYTHING in self.docker_allow

    def lists_host(self, host: str) -> bool:
        """Whether *host* is allowed by its name, whatever its address is."""
        name = host.lower().rstrip(".")
        return any(fnmatchcase(name, entry.lower()) for entry in self.private_hosts)

    def refuses(self, address: Address) -> bool:
        """Whether *address* is private and in no network that the worker allows."""
        if not is_blocked(address):
            return False
        plain = normalize_address(address)
        return not any(plain in network for network in self._networks())

    def _networks(self) -> list[ipaddress.IPv4Network | ipaddress.IPv6Network]:
        networks = []
        for entry in self.private_hosts:
            try:
                networks.append(ipaddress.ip_network(entry, strict=False))
            except ValueError:
                continue
        return networks

    def allowed_address(self, key: str, host: str) -> str:
        """The first address of *host*, after a check of all its addresses.

        Raises:
            NotAllowedError: One of the addresses is private and not allowed, or the name cannot be resolved
        """
        try:
            addresses = addresses_of(host)
        except ValueError as error:
            raise NotAllowedError(
                f"'{key}': {error}. The worker allows a host by its name in {PRIVATE_HOSTS}."
            ) from error
        for address in addresses:
            if self.refuses(address):
                raise NotAllowedError(
                    f"'{key}' names {host}, which has the private address {address}. "
                    f"The worker allows private hosts in {PRIVATE_HOSTS}."
                )
        return str(addresses[0])


def _resolved(path: str) -> Path:
    return Path(os.path.realpath(Path(path).expanduser()))


def _working_directory() -> list[Path]:
    try:
        directory = _resolved(".")
    except OSError:
        return []
    return [] if directory == Path("/") else [directory]


def _program(value: str) -> str:
    return str(Path(shutil.which(value) or value).absolute())


class GuardedTask(Task):
    """A task that asks the policy of its worker before it uses a file, a program or a host."""

    policy: WorkerPolicy | None = None

    def __init__(self, *, policy: WorkerPolicy | None = None) -> None:
        if policy is not None:
            self.policy = policy

    def worker_policy(self) -> WorkerPolicy:
        return self.policy if self.policy is not None else WorkerPolicy.from_env()
