"""Circuit breaker management for Stabilize.

Provides per-workflow circuit breakers using CircuitProtectorPolicy
from resilient_circuit.
"""

from __future__ import annotations

import inspect
import logging
import os
import re
import threading
from collections import OrderedDict
from datetime import timedelta
from fractions import Fraction
from typing import TYPE_CHECKING, cast

from resilient_circuit import CircuitProtectorPolicy
from resilient_circuit.storage import CircuitBreakerStorage, InMemoryStorage

from stabilize.errors import is_transient
from stabilize.persistence.connection import require_parseable_conninfo
from stabilize.redaction import redact_text
from stabilize.resilience.circuit_limit import WindowedLimit
from stabilize.resilience.circuit_storage import WorkflowCircuitStorage, stored_key

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from typing import Any

    from stabilize.resilience.config import ResilienceConfig


def _takes_tenant(method: Callable[..., Any]) -> bool:
    try:
        parameters = inspect.signature(method).parameters.values()
    except (TypeError, ValueError):
        return True
    return any(parameter.name == "tenant" or parameter.kind is parameter.VAR_KEYWORD for parameter in parameters)


def circuit_for(
    factory: WorkflowCircuitFactory, workflow_execution_id: str, task_type: str, tenant: str
) -> CircuitProtectorPolicy:
    """The circuit that *factory* gives. A factory whose method has no parameter ``tenant`` is called without it."""
    known = {"tenant": tenant} if _takes_tenant(factory.get_circuit) else {}
    return factory.get_circuit(workflow_execution_id=workflow_execution_id, task_type=task_type, **known)


def clear_circuits(
    factory: WorkflowCircuitFactory, workflow_execution_id: str, failed_task_types: Iterable[str], tenant: str
) -> None:
    """Let *factory* remove the circuits of a workflow, with the same rule for ``tenant`` as ``circuit_for``."""
    known = {"tenant": tenant} if _takes_tenant(factory.clear_workflow_circuits) else {}
    factory.clear_workflow_circuits(workflow_execution_id, failed_task_types, **known)


def _should_trip_circuit(error: Exception | None) -> bool:
    """Determine if an error should count towards circuit breaker failure threshold.

    TransientErrors are expected (retryable) failures and should NOT trip the circuit.
    Only permanent/unexpected errors should trip the circuit breaker.

    Also handles BulkheadError wrapping where the original TransientError is in __cause__.

    Args:
        error: The exception to check (may be None)

    Returns:
        True if this error should count as a circuit breaker failure
    """
    if error is None:
        return True  # No error info means unexpected failure
    return not is_transient(error)


logger = logging.getLogger(__name__)


class CircuitStorageUnavailableError(RuntimeError):
    """Raised when shared breaker storage was requested but cannot be created."""


_POSTGRES_SCHEMES = {"postgres", "postgresql"}

_LIBPQ_KEYWORD_RE = re.compile(r"(?i)\b(host|hostaddr|dbname|service)\s*=")


def _is_postgres_dsn(database_url: str | None) -> bool:
    """Whether *database_url* addresses PostgreSQL, in any form libpq accepts.

    A prefix test against "postgresql" alone misses three forms this codebase
    itself produces or accepts -- ``postgres://`` (emitted by build_db_url and
    accepted by parse_db_url), an upper-case scheme, and a libpq keyword/value
    string -- and each miss silently selects process-local circuit state.
    """
    if not database_url:
        return False

    candidate = database_url.strip()
    scheme, separator, _rest = candidate.partition("://")
    if separator:
        base_scheme = scheme.lower().partition("+")[0]
        return base_scheme in _POSTGRES_SCHEMES

    if candidate.lower().startswith("sqlite"):
        return False
    return bool(_LIBPQ_KEYWORD_RE.search(candidate))


def _strict_storage_required() -> bool:
    """Whether an unusable PostgreSQL breaker store must abort startup."""
    return os.environ.get("STABILIZE_CIRCUIT_STORAGE_STRICT", "").lower() in {"1", "true", "yes"}


def _degrade_or_raise(reason: str, error: BaseException | None) -> CircuitBreakerStorage:
    """Handle a PostgreSQL breaker-store failure.

    A ``postgresql://`` URL is an explicit request for circuit state SHARED
    across instances. Silently substituting process-local state means a
    breaker that should be open everywhere stays closed on every other
    worker, so the failure is reported at ERROR, and raises outright when
    STABILIZE_CIRCUIT_STORAGE_STRICT is set.
    """
    if _strict_storage_required():
        raise CircuitStorageUnavailableError(
            f"PostgreSQL circuit breaker storage is unavailable ({reason}) and STABILIZE_CIRCUIT_STORAGE_STRICT is set"
        ) from error
    logger.error(
        "PostgreSQL circuit breaker storage unavailable (%s). Falling back to IN-MEMORY "
        "storage: circuit state is now PROCESS-LOCAL and is NOT shared across instances, "
        "so a breaker open on this worker stays closed on every other one. Set "
        "STABILIZE_CIRCUIT_STORAGE_STRICT=1 to fail startup instead.",
        reason,
    )
    return InMemoryStorage()


def _create_storage(database_url: str | None) -> CircuitBreakerStorage:
    """Create circuit breaker storage based on database URL.

    Args:
        database_url: Database connection string

    Returns:
        PostgresStorage for PostgreSQL, InMemoryStorage otherwise
    """
    if _is_postgres_dsn(database_url):
        try:
            from resilient_circuit.storage import PostgresStorage

            # Pass the connection string through verbatim. psycopg3 accepts
            # both `postgresql://` URLs and libpq conninfo, and RC's
            # PostgresStorage forwards it straight to psycopg.connect() — so a
            # URL's query string survives intact. Hand-parsing the URL into
            # `host=... dbname=...` here used to drop TLS options (sslmode,
            # sslcert, sslkey, sslrootcert), silently forcing the breaker onto
            # in-memory storage on TLS-mandatory databases.
            conn_string = (database_url or "").strip().replace("+psycopg", "")
            scheme, separator, rest = conn_string.partition("://")
            if separator:
                conn_string = f"{scheme.lower()}://{rest}"

            require_parseable_conninfo(conn_string)
            storage = PostgresStorage(connection_string=conn_string)
        except ImportError as exc:
            return _degrade_or_raise("psycopg/resilient-circuit not available", exc)
        except Exception as exc:
            return _degrade_or_raise(f"{type(exc).__name__}: {redact_text(str(exc))}", None)
        # Logged only once construction has actually succeeded: an INFO line
        # emitted before the attempt reads as confirmation of a backend that
        # may never have been created.
        logger.info("Using PostgreSQL storage for circuit breakers")
        return storage
    # SQLite or no database: use in-memory storage
    # Circuit state is per-process only (not shared across instances)
    logger.info(
        "Using in-memory storage for circuit breakers (no PostgreSQL DSN configured); circuit state is process-local"
    )
    return InMemoryStorage()


class WorkflowCircuitFactory:
    """Creates per-workflow, per-task-type circuit breakers.

    Each workflow execution gets isolated circuit breakers, so failures
    in one workflow don't affect others.

    Storage selection:
    - PostgreSQL: Shared state across instances via PostgresStorage
      (``resilient-circuit-cli pg-setup`` creates its table)
    - SQLite: In-memory storage (per-process, not shared)

    Example:
        config = ResilienceConfig.from_env()
        factory = WorkflowCircuitFactory(config)

        # Get circuit for a specific workflow and task type
        circuit = factory.get_circuit(
            workflow_execution_id="01ABC...",
            task_type="http"
        )

        @circuit
        def make_request():
            return requests.get("https://api.example.com")
    """

    def __init__(self, config: ResilienceConfig) -> None:
        """Initialize the circuit factory.

        Args:
            config: Resilience configuration
        """
        self.config = config
        self._storage = _create_storage(config.database_url)
        self._circuits: OrderedDict[tuple[str, str, str], CircuitProtectorPolicy] = OrderedDict()
        # get_circuit/clear_workflow_circuits run on concurrent QueueProcessor
        # worker threads; OrderedDict mutation (move_to_end/popitem/del) is not
        # thread-safe on its own.
        self._lock = threading.Lock()

    def get_circuit(
        self,
        workflow_execution_id: str,
        task_type: str,
        tenant: str = "",
    ) -> CircuitProtectorPolicy:
        """Get or create a circuit breaker for a workflow + task type.

        Args:
            workflow_execution_id: The workflow execution ID
            task_type: The task type
            tenant: The tenant of the workflow

        Returns:
            CircuitProtectorPolicy for this workflow + task type combination
        """
        key = (workflow_execution_id, task_type, tenant)

        with self._lock:
            if key in self._circuits:
                # Move to end (most recently used)
                self._circuits.move_to_end(key)
                return self._circuits[key]

            # Evict if full
            if len(self._circuits) >= self.config.circuit_cache_size:
                # Remove oldest (first item)
                self._circuits.popitem(last=False)

            limit = WindowedLimit(self.config.circuit_failure_threshold, self.config.circuit_window)
            circuit = CircuitProtectorPolicy(
                resource_key=task_type,
                storage=WorkflowCircuitStorage(self._storage, workflow_execution_id, tenant),
                failure_limit=cast("Fraction", limit),
                success_limit=Fraction(1, 1),
                cooldown=timedelta(seconds=self.config.circuit_cooldown_seconds),
                # Don't trip circuit on TransientErrors - they're expected retryable failures
                should_handle=_should_trip_circuit,
            )
            self._circuits[key] = circuit
        logger.debug(
            "Created circuit breaker for workflow=%s, task_type=%s",
            workflow_execution_id,
            task_type,
        )

        return circuit

    def clear_workflow_circuits(
        self, workflow_execution_id: str, failed_task_types: Iterable[str] = (), tenant: str = ""
    ) -> None:
        """Remove the circuits of a completed workflow and the state stored for them.

        CompleteWorkflowHandler calls this.

        Args:
            workflow_execution_id: The workflow execution ID
            failed_task_types: Task types with a failure in this workflow. Another process may have
                stored state for them.
            tenant: The tenant of the workflow. A state that 0.41.0 stored without the tenant goes too.
        """
        stored = set(failed_task_types)
        with self._lock:
            cleared = [key for key in self._circuits if key[0] == workflow_execution_id and key[2] == tenant]
            for key in cleared:
                storage = self._circuits.pop(key).storage
                if isinstance(storage, WorkflowCircuitStorage):
                    storage.release()
                    if storage.has_row:
                        stored.add(key[1])

        for task_type in sorted(stored):
            for key_tenant in {tenant, ""}:
                self._storage.delete_state(stored_key(workflow_execution_id, task_type, key_tenant))

        if cleared:
            logger.debug("Cleared %d circuit(s) for workflow=%s", len(cleared), workflow_execution_id)
