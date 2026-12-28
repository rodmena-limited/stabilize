"""Enterprise-ready ShellTask for executing shell commands.

This module provides a production-ready ShellTask with:
- Working directory support
- Environment variable injection
- Shell selection (bash, sh, custom)
- Stdin input support
- Output size limits (prevent OOM)
- Expected exit codes (for tools that return non-zero on success)
- Secret masking in logs
- Binary output mode
- {key} placeholder substitution with upstream outputs
- Cross-platform process tree cleanup (uses psutil when available)
- Linux-specific PR_SET_PDEATHSIG for auto-cleanup when parent dies
"""

from __future__ import annotations

import base64
import contextlib
import ctypes
import logging
import os
import re
import signal
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from stabilize.errors import TransientError
from stabilize.models.stage.planned_digests import guarded_context
from stabilize.tasks.directories import working_directory
from stabilize.tasks.output_text import output_text
from stabilize.tasks.result import TaskResult
from stabilize.tasks.secret_values import masked, secret_values, without_secrets
from stabilize.tasks.shell_evaluation import PlaceholderError, shell_name
from stabilize.tasks.shell_placeholders import fill, fill_for_log
from stabilize.tasks.worker_policy import INHERIT_ENV, GuardedTask, NotAllowedError

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

logger = logging.getLogger(__name__)

# Loaded once in the parent process: ctypes.CDLL inside a post-fork
# preexec_fn is not fork-safe in a multithreaded process (see _preexec_fn).
_LINUX_LIBC = None
if sys.platform == "linux":
    try:
        _LINUX_LIBC = ctypes.CDLL("libc.so.6", use_errno=True)
    except OSError:
        _LINUX_LIBC = None

_MASK = "__masked__"
_VARIABLE = re.compile(r"\$\{?([A-Za-z_][A-Za-z0-9_]*)")

# Keys that should not be substituted as placeholders
RESERVED_KEYS = frozenset(
    {
        "command",
        "timeout",
        "cwd",
        "env",
        "shell",
        "stdin",
        "max_output_size",
        "expected_codes",
        "secrets",
        "binary",
        "continue_on_failure",
        "restart_on_failure",
    }
)


class ShellTask(GuardedTask):
    """Enterprise-ready shell command execution.

    Executes shell commands with full control over execution environment,
    input/output handling, and error management.

    Context Parameters:
        command (str): The shell command to execute (required)
        timeout (int): Command timeout in seconds (default: 60)
        cwd (str): Working directory for command execution
        env (dict): Additional environment variables to set
        shell (bool|str): True for default shell, or path to shell executable
            (``env`` and ``shell`` count only when the stage declares them)
        stdin (str): Input to send to command's stdin
        max_output_size (int): Max bytes for stdout/stderr (default: 10MB)
        expected_codes (list[int]): Exit codes to treat as success (default: [0])
        secrets (list[str]): Context keys, and names in ``env``, whose values are masked in logs and outputs
        binary (bool): If True, capture output as bytes (default: False)
        continue_on_failure (bool): If True, return failed_continue instead of terminal
        restart_on_failure (bool): If True, raise TransientError on failure to trigger
                                   automatic retry with backoff (for long-running services)

    Outputs:
        stdout (str|bytes): Command standard output (stripped if text mode)
        stderr (str|bytes): Command standard error (stripped if text mode)
        returncode (int): Command exit code
        truncated (bool): True if output was truncated due to size limit
        stdout_b64 (str): Base64-encoded stdout (only if binary=True)

    Environment:
        The command gets ``env`` and a fixed list of the worker's variables, such as
        PATH, HOME, LANG and TZ. The worker names others in STABILIZE_TASK_INHERIT_ENV.

    Placeholder Substitution:
        Each {key} in the command is replaced with stage.context[key], quoted
        for the place where it stands, so the shell reads the value as text
        inside and outside quotes. This includes outputs from upstream stages.
        ${key} is a shell variable and is not replaced. A value that cannot be
        quoted at its place, such as text in $(( )), fails the task.

    Examples:
        # Basic command
        context={"command": "ls -la"}

        # With working directory
        context={"command": "npm install", "cwd": "/app/frontend"}

        # With environment variables
        context={"command": "./deploy.sh", "env": {"AWS_REGION": "us-east-1"}}

        # With custom shell
        context={"command": "source venv/bin/activate && pytest", "shell": "/bin/bash"}

        # With stdin input
        context={"command": "cat", "stdin": "Hello World"}

        # Allow grep's exit code 1 (no match)
        context={"command": "grep pattern file.txt", "expected_codes": [0, 1]}

        # Mask secrets in logs
        context={
            "command": "curl -H 'Authorization: Bearer {token}' https://api.example.com",
            "token": "secret123",
            "secrets": ["token"]
        }

        # Binary output
        context={"command": "cat image.png", "binary": True}

        # Using upstream output
        context={"command": "echo 'Previous output: {stdout}'"}
    """

    def execute(self, stage: StageExecution) -> TaskResult:
        """Execute the shell command with all configured options."""
        return without_secrets(self._execute(stage), stage.context)

    def _execute(self, stage: StageExecution) -> TaskResult:
        context = guarded_context(stage.context, "shell")
        command = context.get("command")
        if not command:
            return TaskResult.terminal(error="No 'command' specified in context")

        # Extract options with defaults
        timeout: int = context.get("timeout", 60)
        env: dict[str, str] = context.get("env") or {}
        shell: bool | str = context.get("shell", True)
        stdin_input: str | None = context.get("stdin")
        max_output_size: int = context.get("max_output_size", 10 * 1024 * 1024)
        expected_codes: list[int] = context.get("expected_codes", [0])
        secrets: list[str] = context.get("secrets") or []
        binary: bool = context.get("binary", False)
        continue_on_failure: bool = context.get("continue_on_failure", False)
        restart_on_failure: bool = context.get("restart_on_failure", False)

        values = {key: str(value) for key, value in context.items() if key not in RESERVED_KEYS and value is not None}
        policy = self.worker_policy()
        full_env = policy.child_env(env)
        try:
            filled = fill(command, values, shell_name(shell), full_env)
        except PlaceholderError as e:
            return TaskResult.terminal(error=f"The command was not run: {e}")
        log_command = fill_for_log(command, {**values, **{key: _MASK for key in secrets if key in values}})

        try:
            cwd = working_directory(stage.context, policy)
        except NotAllowedError as e:
            return TaskResult.terminal(error=f"The command was not run: {e}")
        withheld = sorted(
            name for name in set(_VARIABLE.findall(command)) if name in os.environ and name not in full_env
        )
        if withheld:
            logger.warning(
                "The command of stage %s uses %s. The worker has this variable and does not pass it on; it names "
                "the variables that a command inherits in %s.",
                stage.name,
                ", ".join(withheld),
                INHERIT_ENV,
            )

        hidden = secret_values(secrets, context, env)
        log_command = masked(log_command, hidden)

        logger.debug("ShellTask executing: %s", log_command.replace(_MASK, "***"))

        try:
            # Build subprocess arguments for Popen
            popen_kwargs: dict[str, Any] = {
                "stdout": subprocess.PIPE,
                "stderr": subprocess.PIPE,
                "preexec_fn": self._preexec_fn,  # Process isolation + Linux auto-cleanup
            }

            if isinstance(shell, str):
                real_path = os.path.realpath(shell)
                if not Path(real_path).is_file():
                    return TaskResult.terminal(error=f"Shell not found: {shell}")
                if not os.access(real_path, os.X_OK):
                    return TaskResult.terminal(error=f"Shell not executable: {shell}")
                if not Path(real_path).is_absolute():
                    return TaskResult.terminal(error=f"Shell must be an absolute path: {shell}")
                popen_kwargs["shell"] = True
                popen_kwargs["executable"] = real_path
            else:
                popen_kwargs["shell"] = shell

            # Handle stdin - must use PIPE for input
            if stdin_input is not None:
                popen_kwargs["stdin"] = subprocess.PIPE

            # Optional arguments
            if cwd:
                popen_kwargs["cwd"] = cwd
            popen_kwargs["env"] = full_env

            # Execute command using Popen for process group management
            proc: subprocess.Popen[bytes] = subprocess.Popen(filled, **popen_kwargs)

            try:
                # Communicate with timeout
                stdin_data: bytes | None = None
                if stdin_input is not None:
                    stdin_data = stdin_input.encode()

                stdout_bytes, stderr_bytes = proc.communicate(input=stdin_data, timeout=timeout)

            except subprocess.TimeoutExpired as timeout_error:
                # Kill entire process tree on timeout
                self._kill_process_tree(proc)
                # Collect any partial output
                try:
                    stdout_bytes, stderr_bytes = proc.communicate(timeout=2)
                except subprocess.TimeoutExpired:
                    stdout_bytes = b""
                    stderr_bytes = b""
                    proc.kill()
                    proc.wait()

                timeout_outputs: dict[str, Any] = {"returncode": -1, "truncated": False}
                for name, raw in (("stdout", stdout_bytes), ("stderr", stderr_bytes)):
                    if raw:
                        kept = masked(raw, hidden)[:max_output_size]
                        timeout_outputs[name] = kept if binary else output_text(kept).strip()

                error_msg = f"Command timed out after {timeout}s"
                if restart_on_failure:
                    raise TransientError(
                        error_msg, context_update={"_last_outputs": timeout_outputs}
                    ) from timeout_error
                if continue_on_failure:
                    return TaskResult.failed_continue(error=error_msg, outputs=timeout_outputs)
                return TaskResult.terminal(error=error_msg, context=timeout_outputs)

            stdout_bytes = masked(stdout_bytes, hidden)
            stderr_bytes = masked(stderr_bytes, hidden)
            truncated = len(stdout_bytes) > max_output_size or len(stderr_bytes) > max_output_size
            stdout_bytes = stdout_bytes[:max_output_size]
            stderr_bytes = stderr_bytes[:max_output_size]

            outputs: dict[str, Any] = {
                "returncode": proc.returncode,
                "truncated": truncated,
            }

            if binary:
                outputs["stdout"] = stdout_bytes
                outputs["stderr"] = stderr_bytes
                outputs["stdout_b64"] = base64.b64encode(stdout_bytes).decode("ascii")
            else:
                outputs["stdout"] = output_text(stdout_bytes).strip()
                outputs["stderr"] = output_text(stderr_bytes).strip()

            # Check exit code
            if proc.returncode in expected_codes:
                return TaskResult.success(outputs=outputs)
            error_msg = f"Command exited with code {proc.returncode} (expected: {expected_codes})"
            if outputs.get("stderr"):
                error_msg += f": {outputs['stderr'][:200]}"

            if restart_on_failure:
                raise TransientError(error_msg, context_update={"_last_outputs": outputs})

            if continue_on_failure:
                return TaskResult.failed_continue(error=error_msg, outputs=outputs)
            return TaskResult.terminal(error=error_msg, context=outputs)

        except TransientError:
            # Let TransientError propagate for retry handling
            raise

        except FileNotFoundError as e:
            return TaskResult.terminal(error=f"Command or shell not found: {e}")

        except PermissionError as e:
            return TaskResult.terminal(error=f"Permission denied: {e}")

        except OSError as e:
            return TaskResult.terminal(error=f"OS error: {e}")

        except Exception as e:
            return TaskResult.terminal(error=f"Unexpected error: {e}")

    def _preexec_fn(self) -> None:
        """Pre-exec function for subprocess to set up process isolation.

        Creates a new session (process group) and on Linux, sets PR_SET_PDEATHSIG
        to automatically kill the process when the parent dies.

        Fork-safety: only async-signal-safe work may run between fork and
        exec in a multithreaded parent. Loading libc with ctypes.CDLL here
        could deadlock on allocator/loader locks, so the handle is loaded
        once at module import (in the parent) and the child only makes the
        plain prctl C call.
        """
        os.setsid()  # Create new session (same as start_new_session=True)

        # Linux-only: auto-kill child when parent dies
        if _LINUX_LIBC is not None:
            try:
                pr_set_pdeathsig = 1
                _LINUX_LIBC.prctl(pr_set_pdeathsig, signal.SIGKILL)
            except (OSError, AttributeError):
                pass  # Not available, continue without it

    def _kill_process_tree(self, proc: subprocess.Popen[Any]) -> None:
        """Kill process and all its descendants using psutil (cross-platform).

        Uses psutil to traverse the entire process tree and kill all descendants,
        which is more robust than process group killing for processes that escape
        the process group.

        Falls back to process group killing if psutil is not available.

        Args:
            proc: The Popen process object
        """
        try:
            import psutil

            try:
                parent = psutil.Process(proc.pid)
                children = parent.children(recursive=True)

                # Send SIGTERM to all (children first, leaf to root)
                for child in reversed(children):
                    with contextlib.suppress(psutil.NoSuchProcess):
                        child.send_signal(signal.SIGTERM)

                with contextlib.suppress(psutil.NoSuchProcess):
                    parent.send_signal(signal.SIGTERM)

                # Wait for processes to exit, then SIGKILL survivors
                _gone, alive = psutil.wait_procs([*children, parent], timeout=5)
                for p in alive:
                    with contextlib.suppress(psutil.NoSuchProcess):
                        p.kill()

            except psutil.NoSuchProcess:
                pass  # Process already dead

        except ImportError:
            # psutil not installed, fall back to process group killing
            self._kill_process_group_fallback(proc)

    def _kill_process_group_fallback(self, proc: subprocess.Popen[Any]) -> None:
        """Kill the entire process group for cleanup on timeout (fallback).

        Uses SIGTERM first, then SIGKILL if processes don't exit gracefully.
        This ensures child processes spawned by the shell command are also killed.

        This is the fallback when psutil is not available.

        Args:
            proc: The Popen process object
        """
        try:
            # Get the process group ID (same as PID since we used setsid)
            pgid = os.getpgid(proc.pid)

            # Send SIGTERM to the process group
            os.killpg(pgid, signal.SIGTERM)

            # Give processes time to exit gracefully
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                # Force kill with SIGKILL if still running
                try:
                    os.killpg(pgid, signal.SIGKILL)
                    proc.wait(timeout=2)
                except (ProcessLookupError, OSError):
                    pass  # Process already dead

        except (ProcessLookupError, OSError):
            # Process or process group already dead
            pass
