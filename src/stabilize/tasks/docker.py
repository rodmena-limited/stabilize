"""DockerTask for executing Docker commands.

This module provides a production-ready DockerTask with:
- Container lifecycle management (run, exec, stop, rm)
- Image management (build, pull, images)
- Volume and network support
- Environment variable injection
- Detached mode support
"""

from __future__ import annotations

import logging
import subprocess
import uuid
from typing import TYPE_CHECKING, Any

from stabilize.models.stage.planned_digests import guarded_context
from stabilize.tasks.docker_commands import DockerCommandMixin
from stabilize.tasks.docker_guard import checked
from stabilize.tasks.output_text import output_text
from stabilize.tasks.result import TaskResult

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

logger = logging.getLogger(__name__)


class DockerTask(DockerCommandMixin):
    """Execute Docker commands.

    Supports container lifecycle, image management, and inspection commands.

    Context Parameters:
        action (str): Action to perform (default: run)
            - run: Run a container
            - exec: Execute command in running container
            - build: Build an image
            - pull: Pull an image
            - ps: List containers
            - images: List images
            - logs: Get container logs
            - stop: Stop a container
            - rm: Remove a container

        For 'run' action:
            image (str): Docker image name (required)
            command (str|list): Command to run in container (optional)
            name (str): Container name (optional)
            volumes (list[str]): Volume mounts as "host:container" (optional). The host path has to lie
                in a directory of STABILIZE_TASK_FILE_ROOTS, by default the worker's working directory
            ports (list[str]): Port mappings as "host:container" (optional)
            environment (dict): Environment variables (optional)
            workdir (str): Working directory in container (optional)
            network (str): Docker network to connect (optional). "host" and "container:<name>" need
                "host-network" and "container-network" in STABILIZE_TASK_DOCKER_ALLOW
            remove (bool): Remove container after run (default: True)
            detach (bool): Run in detached mode (default: False)
            entrypoint (str|list): Override container entrypoint (optional)
            user (str): Run as user, e.g., "1000:1000" or "root" (optional)
            hostname (str): Container hostname (optional)
            privileged (bool): Run in privileged mode (default: False). Needs allow_privileged, and
                "privileged" in STABILIZE_TASK_DOCKER_ALLOW
            cap_add (list[str]): Add Linux capabilities (optional). A dangerous one needs
                allow_dangerous_capabilities, and "capabilities" in STABILIZE_TASK_DOCKER_ALLOW
            cap_drop (list[str]): Drop Linux capabilities (optional)
            memory (str): Memory limit, e.g., "512m", "2g" (optional)
            memory_swap (str): Memory + swap limit (optional)
            cpus (str): CPU limit, e.g., "0.5", "2" (optional)
            gpus (str): GPU access, e.g., "all", "device=0" (optional)
            shm_size (str): Shared memory size (optional)
            tmpfs (list[str]): tmpfs mounts (optional)
            read_only (bool): Read-only root filesystem (default: False)
            security_opt (list[str]): Security options (optional). Any but no-new-privileges needs
                "security-opt" in STABILIZE_TASK_DOCKER_ALLOW
            ulimit (dict): Ulimit settings as {name: value} (optional)
            labels (dict): Container labels (optional)
            dns (list[str]): Custom DNS servers (optional)
            extra_hosts (list[str]): Add host mappings as "host:ip" (optional)
            init (bool): Run init inside container (default: False)
            platform (str): Target platform, e.g., "linux/amd64" (optional)
            pull (str): Pull policy: "always", "never", "missing" (optional)
            restart (str): Restart policy: "no", "always", "on-failure" (optional)
            stdin_open (bool): Keep stdin open (default: False)
            tty (bool): Allocate pseudo-TTY (default: False)

        For 'exec' action:
            name (str): Container name (required)
            command (str|list): Command to execute (required)

        For 'build' action:
            tag (str): Image tag (optional)
            dockerfile (str): Dockerfile path (default: Dockerfile)
            context (str): Build context path (default: .)
            build_args (dict): Build arguments (optional)
            no_cache (bool): Disable build cache (default: False)

        Common:
            timeout (int): Command timeout in seconds (default: 14400 = 4 hours)
            continue_on_failure (bool): Return failed_continue on error

    Outputs:
        stdout (str): Command standard output
        stderr (str): Command standard error
        exit_code (int): Command exit code
        container_id (str): Container ID (for run with detach)
        image_id (str): Image ID (for build)

    Examples:
        # Run container
        context = {
            "action": "run",
            "image": "alpine:latest",
            "command": "echo Hello",
        }

        # Run with environment and volumes
        context = {
            "action": "run",
            "image": "python:3.11",
            "volumes": ["/app:/app"],
            "environment": {"DEBUG": "true"},
            "command": "python /app/script.py",
        }

        # Build image
        context = {
            "action": "build",
            "tag": "myapp:latest",
            "context": "./docker",
        }
    """

    SUPPORTED_ACTIONS = frozenset(
        {
            "run",
            "exec",
            "build",
            "pull",
            "ps",
            "images",
            "logs",
            "stop",
            "rm",
        }
    )

    def execute(self, stage: StageExecution) -> TaskResult:
        """Execute Docker command."""
        context = guarded_context(stage.context, "docker")
        action = context.get("action", "run")
        timeout = context.get("timeout", 14400)  # 4 hours for long-running workflows
        continue_on_failure = context.get("continue_on_failure", False)

        if action not in self.SUPPORTED_ACTIONS:
            return TaskResult.terminal(
                error=f"Unsupported action '{action}'. Supported: {sorted(self.SUPPORTED_ACTIONS)}"
            )

        try:
            context.update(checked(action, context, self.worker_policy()))
        except ValueError as e:
            return TaskResult.terminal(error=str(e))

        # Check Docker availability
        try:
            subprocess.run(
                ["docker", "version"],
                capture_output=True,
                timeout=10,
                check=True,
            )
        except (subprocess.CalledProcessError, FileNotFoundError, subprocess.TimeoutExpired):
            return TaskResult.terminal(error="Docker is not available. Ensure Docker is installed and running.")

        # Ensure run containers are addressable so a timeout can clean up:
        # without --name, a client-side kill after TimeoutExpired has no
        # target and the container keeps running (with --rm it is only
        # removed when IT exits, not when the docker CLI dies).
        if action == "run" and not context.get("name"):
            context["name"] = stage.context["name"] = f"stabilize-run-{uuid.uuid4().hex[:12]}"

        # Build command based on action
        try:
            cmd = self._build_command(action, context)
        except ValueError as e:
            return TaskResult.terminal(error=str(e))

        logger.debug("DockerTask %s: image %s, name %s", action, context.get("image"), context.get("name"))

        try:
            result = subprocess.run(
                cmd,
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
                "truncated": truncated,
            }

            # Extract container/image ID for relevant actions
            if action == "run" and context.get("detach"):
                outputs["container_id"] = result.stdout.strip()[:12]
            elif action == "build" and result.returncode == 0:
                for line in result.stdout.split("\n"):
                    if "Successfully built" in line:
                        outputs["image_id"] = line.split()[-1]
                        break

            if result.returncode == 0:
                logger.debug("DockerTask success")
                return TaskResult.success(outputs=outputs)
            error_msg = f"Docker command failed with exit code {result.returncode}"
            if continue_on_failure:
                return TaskResult.failed_continue(error=error_msg, outputs=outputs)
            return TaskResult.terminal(error=error_msg, context=outputs)

        except subprocess.TimeoutExpired:
            error_msg = f"Docker command timed out after {timeout}s"
            # Killing the docker CLI does not stop the container; kill it by
            # name so it does not keep consuming resources as an orphan.
            if action == "run" and context.get("name"):
                try:
                    subprocess.run(
                        ["docker", "kill", context["name"]],
                        capture_output=True,
                        timeout=30,
                        check=False,
                    )
                    logger.warning("Killed timed-out container %s", context["name"])
                except Exception as kill_error:
                    logger.warning(
                        "Failed to kill timed-out container %s: %s",
                        context["name"],
                        kill_error,
                    )
            if continue_on_failure:
                return TaskResult.failed_continue(error=error_msg)
            return TaskResult.terminal(error=error_msg)
