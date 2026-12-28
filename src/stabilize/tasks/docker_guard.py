"""Refuses Docker arguments that give a container more of the host than the worker allows."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

from stabilize.tasks.worker_policy import DOCKER_ALLOW, NotAllowedError

if TYPE_CHECKING:
    from stabilize.tasks.worker_policy import WorkerPolicy

DANGEROUS_CAPABILITIES = frozenset(
    {
        "ALL",
        "AUDIT_CONTROL",
        "BPF",
        "CHECKPOINT_RESTORE",
        "DAC_READ_SEARCH",
        "MAC_ADMIN",
        "MAC_OVERRIDE",
        "NET_ADMIN",
        "NET_RAW",
        "PERFMON",
        "SYSLOG",
        "SYS_ADMIN",
        "SYS_BOOT",
        "SYS_MODULE",
        "SYS_PTRACE",
        "SYS_RAWIO",
        "SYS_TIME",
    }
)
_HARMLESS_SECURITY_OPTIONS = frozenset(
    {"no-new-privileges", "no-new-privileges:true", "no-new-privileges=true", "no-new-privileges=1"}
)
_CAPABILITY = re.compile(r"[A-Z_]+\Z")
_NETWORK = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*\Z")
_REMOTE_BUILD_CONTEXT = re.compile(r"(?:https?|git|ssh)://|git@")


def refusal(action: str, context: dict[str, Any], policy: WorkerPolicy) -> str | None:
    """Why this worker does not run ``docker`` *action* for *context*, or None when it does."""
    try:
        for key in ("image", "name", "tag"):
            _check_word(key, context.get(key))
        if action == "run":
            _check_privileges(context, policy)
            _check_network(context, policy)
            _check_mounts(context, policy)
        elif action == "build":
            _check_build(context, policy)
    except ValueError as error:
        return str(error)
    return None


def _check_word(key: str, value: Any) -> None:
    if value is None or value == "":
        return
    if not isinstance(value, str) or value.startswith("-") or not value.isprintable() or any(map(str.isspace, value)):
        raise ValueError(f"'{key}' must be a name without white space that does not start with '-': {value!r}")


def _require(policy: WorkerPolicy, permission: str, key: str, value: Any) -> None:
    if not policy.allows_docker(permission):
        raise NotAllowedError(
            f"'{key}': {value!r} is not allowed on this worker. The worker allows it with '{permission}' "
            f"in {DOCKER_ALLOW}."
        )


def _check_privileges(context: dict[str, Any], policy: WorkerPolicy) -> None:
    if context.get("privileged"):
        if not context.get("allow_privileged", False):
            raise ValueError("Privileged mode gives full access to the host and needs 'allow_privileged: true'")
        _require(policy, "privileged", "privileged", True)
    for capability in context.get("cap_add") or []:
        name = str(capability).strip().upper().removeprefix("CAP_")
        if not _CAPABILITY.match(name):
            raise ValueError(f"'cap_add' holds {capability!r}, which is not the name of a capability")
        if name not in DANGEROUS_CAPABILITIES:
            continue
        if not context.get("allow_dangerous_capabilities", False):
            raise ValueError(
                f"The capability {capability!r} is dangerous and needs 'allow_dangerous_capabilities: true'"
            )
        _require(policy, "capabilities", "cap_add", capability)
    for option in context.get("security_opt") or []:
        if str(option).strip().lower() not in _HARMLESS_SECURITY_OPTIONS:
            _require(policy, "security-opt", "security_opt", option)


def _check_network(context: dict[str, Any], policy: WorkerPolicy) -> None:
    network = context.get("network")
    if not network:
        return
    if str(network).startswith("container:"):
        _require(policy, "container-network", "network", network)
    elif not _NETWORK.match(str(network)) or str(network).lower() == "host":
        _require(policy, "host-network", "network", network)


def _check_mounts(context: dict[str, Any], policy: WorkerPolicy) -> None:
    for volume in context.get("volumes") or []:
        host_path, colon, _ = str(volume).partition(":")
        if not host_path.startswith("/"):
            raise ValueError(f"Volume host path must be absolute: {volume}")
        if colon:
            policy.allowed_file("volumes", host_path)


def _check_build(context: dict[str, Any], policy: WorkerPolicy) -> None:
    source = str(context.get("context", "."))
    if source.startswith("-"):
        raise ValueError(f"'context' must be a directory or a URL: {source!r}")
    if not _REMOTE_BUILD_CONTEXT.match(source):
        policy.allowed_file("context", source)
        if context.get("dockerfile"):
            policy.allowed_file("dockerfile", str(context["dockerfile"]))
