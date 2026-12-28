"""Refuses Docker arguments that give a container more of the host than the worker allows."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

from stabilize.models.stage.planned_digests import own_value
from stabilize.redaction import redact_userinfo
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
_REMOTE_BUILD_CONTEXT = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:|[^/]*@[^/]*:|github\.com/")


def checked(action: str, context: dict[str, Any], policy: WorkerPolicy) -> dict[str, Any]:
    """The keys of *context* that hold a path of the host, with the path that was checked.

    Raises:
        ValueError: The worker does not run ``docker`` *action* for *context*
    """
    for key in ("image", "name", "tag"):
        _check_word(key, context.get(key))
    if action == "run":
        _check_privileges(context, policy)
        _check_network(context, policy)
        return _checked_mounts(context, policy)
    return _checked_build(context, policy) if action == "build" else {}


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
    if context.get("gpus"):
        _require(policy, "gpus", "gpus", context["gpus"])


def _check_network(context: dict[str, Any], policy: WorkerPolicy) -> None:
    network = context.get("network")
    if not network:
        return
    if str(network).startswith("container:"):
        _require(policy, "container-network", "network", network)
    elif not _NETWORK.match(str(network)) or str(network).lower() == "host":
        _require(policy, "host-network", "network", network)


def _checked_mounts(context: dict[str, Any], policy: WorkerPolicy) -> dict[str, Any]:
    volumes = []
    for volume in context.get("volumes") or []:
        host_path, colon, target = str(volume).partition(":")
        if not host_path.startswith("/"):
            raise ValueError(f"Volume host path must be absolute: {volume}")
        volumes.append(f"{policy.allowed_file('volumes', host_path)}:{target}" if colon else volume)
    return {"volumes": volumes} if volumes else {}


def _checked_build(context: dict[str, Any], policy: WorkerPolicy) -> dict[str, Any]:
    source, dockerfile = str(context.get("context", ".")), context.get("dockerfile")
    if source.startswith("-"):
        raise ValueError(f"'context' must be a directory or a URL: {source!r}")
    paths: dict[str, Any] = {}
    remote = _REMOTE_BUILD_CONTEXT.match(source) is not None
    if remote:
        _check_remote("context", context, policy)
    else:
        paths["context"] = policy.allowed_file("context", source)
    if dockerfile and remote and _REMOTE_BUILD_CONTEXT.match(str(dockerfile)):
        _check_remote("dockerfile", context, policy)
    elif dockerfile and (not remote or str(dockerfile).startswith(("/", "~", "-"))):
        paths["dockerfile"] = policy.allowed_file("dockerfile", str(dockerfile))
    return paths


def _check_remote(key: str, context: dict[str, Any], policy: WorkerPolicy) -> None:
    address = redact_userinfo(str(context[key]))
    _require(policy, "remote-build", key, address)
    if not own_value(context, key):
        raise NotAllowedError(
            f"'{key}': {address!r} comes from an earlier stage. Docker fetches an address only when the stage that "
            "builds names it itself."
        )
