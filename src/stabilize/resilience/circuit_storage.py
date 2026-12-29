"""The breaker state of one workflow in a storage that all workflows share."""

from __future__ import annotations

import time
from typing import Any

from resilient_circuit.storage import CircuitBreakerStorage

SEPARATOR = ":"
TENANT_SEPARATOR = "@"
FIRST_READ_VALID_SECONDS = 1.0


def stored_key(workflow_execution_id: str, task_type: str, tenant: str = "") -> str:
    """The key under which the shared storage keeps the breaker of a workflow and task type.

    The tenant comes last, so that the key of a store without tenants is the one of earlier releases.
    """
    key = f"{workflow_execution_id}{SEPARATOR}{task_type}"
    return f"{key}{TENANT_SEPARATOR}{tenant}" if tenant else key


class WorkflowCircuitStorage(CircuitBreakerStorage):
    """Puts the workflow's id and its tenant into the key of every read and write.

    ``CircuitProtectorPolicy`` drops its ``namespace`` when it is given a storage, so without this
    adapter all workflows would use one breaker for each task type. An instance belongs to one policy.

    A shared storage may open a connection for each call. The state read when the policy is created
    answers the policy's first admission within a second, and a closed breaker that has seen no failure
    is not written until there is a row for it. After ``release`` nothing is written any more.
    """

    def __init__(self, shared: CircuitBreakerStorage, workflow_execution_id: str, tenant: str = "") -> None:
        self._shared = shared
        self._workflow_execution_id = workflow_execution_id
        self._tenant = tenant
        self.has_row = False
        self._released = False
        self._first_read: tuple[float, dict[str, Any] | None] | None = None
        self._read_before = False

    def _key(self, resource_key: str) -> str:
        return stored_key(self._workflow_execution_id, resource_key, self._tenant)

    def get_state(self, resource_key: str) -> dict[str, Any] | None:
        kept, self._first_read = self._first_read, None
        if kept is not None and time.monotonic() - kept[0] < FIRST_READ_VALID_SECONDS:
            return kept[1]
        state = self._shared.get_state(self._key(resource_key))
        self.has_row = state is not None
        if not self._read_before:
            self._read_before = True
            self._first_read = (time.monotonic(), state)
        return state

    def set_state(
        self,
        resource_key: str,
        state: str,
        failure_count: int,
        open_until: float,
        execution_log: list[bool] | None = None,
    ) -> bool:
        self._first_read = None
        if self._released:
            return True
        if not self.has_row and state == "CLOSED" and not failure_count and all(execution_log or ()):
            return True
        applied = self._shared.set_state(self._key(resource_key), state, failure_count, open_until, execution_log)
        self.has_row = True
        return applied

    def release(self) -> None:
        """Stop writing: the workflow is complete, and a task that still runs may report to its breaker."""
        self._released = True

    def delete_state(self, resource_key: str) -> bool:
        self._first_read = None
        self.has_row = False
        return self._shared.delete_state(self._key(resource_key))
