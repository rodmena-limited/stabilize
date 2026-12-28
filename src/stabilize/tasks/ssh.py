"""SSHTask for executing commands on remote hosts via SSH.

This module provides a production-ready SSHTask with:
- SSH command execution via subprocess
- Key-based and password-less authentication
- Connection timeout handling
- Host key checking options
- Continue on failure support
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
from typing import TYPE_CHECKING, Any

from stabilize.models.stage.planned_digests import declared_or_current, guarded_context
from stabilize.tasks.output_text import output_text
from stabilize.tasks.result import TaskResult
from stabilize.tasks.worker_policy import GuardedTask, NotAllowedError

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

logger = logging.getLogger(__name__)

# Validation regexes for SSH parameters
_VALID_HOST_RE = re.compile(r"^[a-zA-Z0-9._][a-zA-Z0-9._-]*\Z")
_VALID_USER_RE = re.compile(r"^[a-zA-Z0-9._][a-zA-Z0-9._-]*\Z")


class SSHTask(GuardedTask):
    """Execute commands on remote hosts via SSH.

    Uses the ssh CLI command via subprocess for maximum compatibility.
    Key-based authentication is recommended for automation.

    Context Parameters:
        host (str): Remote hostname or IP address (required). A host with a private address has to be
            listed by the worker in STABILIZE_TASK_PRIVATE_HOSTS
        user (str): SSH username (default: current user)
        command (str): Command to execute on remote host (required)
        port (int): SSH port (default: 22)
        key_file (str): Path to private key file (optional), in a directory of STABILIZE_TASK_FILE_ROOTS
        timeout (int): Command timeout in seconds (default: 60)
        strict_host_key (bool): Strict host key checking (default: True)
        connect_timeout (int): SSH connection timeout (default: 10)
        continue_on_failure (bool): Return failed_continue instead of terminal on error

    ``ssh`` reads no configuration file unless the worker names one in STABILIZE_TASK_SSH_CONFIG. It
    connects to the first address of the host, the one that was checked. A host that the worker lists by
    its name is not looked up here.

    Outputs:
        stdout (str): Command standard output
        stderr (str): Command standard error
        exit_code (int): Remote command exit code
        host (str): Target host
        user (str): SSH user

    Example:
        # Simple command
        context = {"host": "server.example.com", "command": "uptime"}

        # With key file
        context = {
            "host": "server.example.com",
            "user": "deploy",
            "key_file": "/home/user/.ssh/deploy_key",
            "command": "systemctl status nginx",
        }

        # Continue on failure (for health checks)
        context = {
            "host": "server.example.com",
            "command": "test -f /app/healthcheck",
            "continue_on_failure": True,
        }
    """

    def execute(self, stage: StageExecution) -> TaskResult:
        """Execute SSH command on remote host."""
        context = guarded_context(stage.context, "ssh")
        host = declared_or_current(context, "host")
        user = declared_or_current(context, "user") if "user" in context else os.environ.get("USER", "")
        command = context.get("command")
        port = context.get("port", 22)
        key_file = context.get("key_file")
        timeout = context.get("timeout", 60)
        strict_host_key = context.get("strict_host_key", True)
        connect_timeout = context.get("connect_timeout", 10)
        continue_on_failure = context.get("continue_on_failure", False)

        if not host:
            return TaskResult.terminal(error="No 'host' specified in context")

        if not _VALID_HOST_RE.match(host):
            return TaskResult.terminal(error="Invalid host: contains disallowed characters")

        if not user:
            return TaskResult.terminal(error="No 'user' specified in context and USER environment variable not set")

        if not _VALID_USER_RE.match(user):
            return TaskResult.terminal(error="Invalid user: contains disallowed characters")

        if not isinstance(port, int) or port < 1 or port > 65535:
            return TaskResult.terminal(error=f"Invalid port: {port}")

        if not str(connect_timeout).isdecimal():
            return TaskResult.terminal(error=f"Invalid connect_timeout: {connect_timeout}")

        if not command:
            return TaskResult.terminal(error="No 'command' specified in context")

        policy = self.worker_policy()
        try:
            if key_file:
                key_file = policy.allowed_file("key_file", key_file)
            address = None if policy.lists_host(host) else policy.allowed_address("host", host)
        except NotAllowedError as e:
            return TaskResult.terminal(error=str(e))

        # Check SSH availability
        try:
            subprocess.run(
                ["ssh", "-V"],
                capture_output=True,
                timeout=5,
                check=False,
            )
        except (FileNotFoundError, subprocess.TimeoutExpired):
            return TaskResult.terminal(error="SSH client not available. Ensure ssh is installed.")

        # Build SSH command
        ssh_cmd = ["ssh", "-F", policy.ssh_config or "/dev/null"]

        # Port
        if port != 22:
            ssh_cmd.extend(["-p", str(port)])

        # Key file
        if key_file:
            ssh_cmd.extend(["-i", key_file, "-o", "IdentitiesOnly=yes"])

        if address is not None and address != host:
            known_as = host.lower() if port == 22 else f"[{host.lower()}]:{port}"
            ssh_cmd.extend(["-o", f"HostName={address}", "-o", f"HostKeyAlias={known_as}"])

        # Connection timeout
        ssh_cmd.extend(["-o", f"ConnectTimeout={connect_timeout}"])

        # Host key checking
        if not strict_host_key:
            ssh_cmd.extend(["-o", "StrictHostKeyChecking=no"])
            ssh_cmd.extend(["-o", "UserKnownHostsFile=/dev/null"])

        # Disable pseudo-terminal allocation for non-interactive commands
        ssh_cmd.append("-T")

        # Batch mode (no password prompts)
        ssh_cmd.extend(["-o", "BatchMode=yes"])

        # Target
        target = f"{user}@{host}"
        ssh_cmd.append(target)

        # Command is passed VERBATIM as the final argv element. subprocess
        # invokes ssh without a local shell, so quoting here would deliver
        # the literal quote characters to the remote shell, which then treats
        # the whole string as a single command word — breaking every command
        # with arguments. The remote shell parses the command; it is the
        # caller's own payload (same trust model as ShellTask's command).
        ssh_cmd.append(command)

        logger.debug("SSHTask runs a command as %s on %s", user, host)

        try:
            result = subprocess.run(
                ssh_cmd,
                check=False,
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
            )

            max_output_size = context.get("max_output_size", 10 * 1024 * 1024)
            stdout = output_text(result.stdout)
            stderr = output_text(result.stderr)
            truncated = False

            if len(stdout) > max_output_size:
                stdout = stdout[:max_output_size]
                truncated = True
            if len(stderr) > max_output_size:
                stderr = stderr[:max_output_size]
                truncated = True

            outputs: dict[str, Any] = {
                "stdout": stdout.strip(),
                "stderr": stderr.strip(),
                "exit_code": result.returncode,
                "host": host,
                "user": user,
                "truncated": truncated,
            }

            if result.returncode == 0:
                logger.debug("SSHTask success on %s", host)
                return TaskResult.success(outputs=outputs)
            if result.returncode == 255:
                # SSH connection error
                error_msg = f"SSH connection failed to {host}: {stderr}"
                if continue_on_failure:
                    return TaskResult.failed_continue(error=error_msg, outputs=outputs)
                return TaskResult.terminal(error=error_msg, context=outputs)
            error_msg = f"Remote command failed with exit code {result.returncode}"
            if continue_on_failure:
                return TaskResult.failed_continue(error=error_msg, outputs=outputs)
            return TaskResult.terminal(error=error_msg, context=outputs)

        except subprocess.TimeoutExpired:
            error_msg = f"SSH command timed out after {timeout}s"
            outputs = {"host": host, "user": user}
            if continue_on_failure:
                return TaskResult.failed_continue(error=error_msg, outputs=outputs)
            return TaskResult.terminal(error=error_msg, context=outputs)
