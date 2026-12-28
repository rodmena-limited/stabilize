"""Resilience configuration for Stabilize.

Provides configuration for bulkheads, circuit breakers, and handler behavior,
with support for loading from environment variables.

Configuration objects are frozen (immutable) to ensure thread safety and
to enable versioning. Each configuration has a fingerprint that can be
used to track which version was used for a workflow execution.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass, field, replace
from fractions import Fraction

from stabilize.resilience.bulkhead_env import DEFAULT, limits_from_env
from stabilize.resilience.circuit_limit import DEFAULT_WINDOW, window_from_env


@dataclass(frozen=True)
class BackoffConfig:
    """Configuration for exponential backoff.

    Attributes:
        min_delay_ms: Minimum delay between retries in milliseconds
        max_delay_ms: Maximum delay between retries in milliseconds
        factor: Multiplication factor for exponential backoff
        jitter: Random jitter factor (0.0 to 1.0) to prevent thundering herd
    """

    min_delay_ms: int = 100
    max_delay_ms: int = 1000
    factor: float = 2.0
    jitter: float = 0.25

    def config_fingerprint(self) -> str:
        """Return deterministic hash of all field values.

        Used for tracking which configuration version was used.
        """
        content = f"BackoffConfig:{self.min_delay_ms}:{self.max_delay_ms}:{self.factor}:{self.jitter}"
        return hashlib.sha256(content.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class HandlerConfig:
    """Handler retry and backoff settings.

    This configuration controls how handlers retry on ConcurrencyError and
    other transient failures. All values have sensible defaults that match
    the previous hardcoded behavior for backward compatibility.

    Environment Variables:
        STABILIZE_HANDLER_MAX_RETRIES: Max ConcurrencyError retries (default: 3, 0 to disable)
        STABILIZE_HANDLER_MIN_DELAY_MS: Min backoff delay in ms (default: 100)
        STABILIZE_HANDLER_MAX_DELAY_MS: Max backoff delay in ms (default: 1000)
        STABILIZE_HANDLER_BACKOFF_FACTOR: Backoff multiplication factor (default: 2.0)
        STABILIZE_HANDLER_JITTER: Backoff jitter factor (default: 0.25)

        STABILIZE_ERROR_MAX_RETRIES: Max retries for error handling paths (default: 10)
        STABILIZE_ERROR_MIN_DELAY_MS: Min backoff for error handling (default: 25)
        STABILIZE_ERROR_MAX_DELAY_MS: Max backoff for error handling (default: 10000)
        STABILIZE_ERROR_BACKOFF_FACTOR: Backoff factor for error handling (default: 2.0)
        STABILIZE_ERROR_JITTER: Jitter for error handling (default: 0.3)

        STABILIZE_MAX_STAGE_WAIT_RETRIES: Max retries waiting for stages (default: 240)
        STABILIZE_SIGNAL_BUFFER_MAX: Max buffered persistent signals per stage (default: 1000)
        STABILIZE_DEFAULT_TASK_TIMEOUT_S: Default task timeout in seconds (default: 14400 = 4 hours)
        STABILIZE_TASK_BACKOFF_MIN_MS: Task retry min delay in ms (default: 1000)
        STABILIZE_TASK_BACKOFF_MAX_MS: Task retry max delay in ms (default: 60000)
        STABILIZE_HANDLER_RETRY_DELAY_S: Re-queue delay in seconds (default: 15)

        STABILIZE_PROCESSOR_POLL_MS: Queue poll frequency in ms (default: 50)
        STABILIZE_PROCESSOR_MAX_WORKERS: Max worker threads (default: 10)
        STABILIZE_DEFAULT_PAGE_SIZE: Default page size for queries (default: 100)

    Attributes:
        concurrency_max_retries: Max retries for ConcurrencyError. Set to 0 to disable.
        concurrency_min_delay_ms: Min backoff delay for concurrency retries
        concurrency_max_delay_ms: Max backoff delay for concurrency retries
        concurrency_backoff_factor: Exponential backoff factor
        concurrency_jitter: Jitter factor to prevent thundering herd

        error_handling_max_retries: Max retries for error handling paths (more aggressive)
        error_handling_min_delay_ms: Min backoff for error handling (starts faster)
        error_handling_max_delay_ms: Max backoff for error handling (allows longer)
        error_handling_backoff_factor: Backoff factor for error handling
        error_handling_jitter: Higher jitter to reduce thundering herd

        max_stage_wait_retries: Max retries waiting for upstream stages
            (with 15s delay, 240 retries = 1 hour)
        signal_buffer_max: Max persistent signals buffered on one stage before
            further signals are refused and dead-lettered
        default_task_timeout_seconds: Default timeout for tasks that don't specify one
        task_backoff_min_delay_ms: Min backoff for task retries
        task_backoff_max_delay_ms: Max backoff for task retries
        handler_retry_delay_seconds: Delay before re-queuing messages
        stage_slot_recheck_max_seconds: Longest delay between two checks of a stage
            that waits for a concurrency slot

        poll_frequency_ms: How often to poll the queue
        max_workers: Maximum concurrent handler threads
        default_page_size: Default page size for repository queries
    """

    # Concurrency retry (for ConcurrencyError)
    concurrency_max_retries: int = 3  # 0 disables retries
    concurrency_min_delay_ms: int = 100
    concurrency_max_delay_ms: int = 1000
    concurrency_backoff_factor: float = 2.0
    concurrency_jitter: float = 0.25

    # Error handling retry (more aggressive for critical paths)
    # Used when recording errors - we should try harder to persist error info
    error_handling_max_retries: int = 10  # 2x normal for critical paths
    error_handling_min_delay_ms: int = 25  # Start faster
    error_handling_max_delay_ms: int = 10000  # Allow longer backoff
    error_handling_backoff_factor: float = 2.0
    error_handling_jitter: float = 0.3  # More jitter to reduce thundering herd

    # Long-running retry limits
    max_stage_wait_retries: int = 240  # With 15s delay = 1 hour

    signal_buffer_max: int = 1000

    # Task execution
    # Default timeout for task execution (4 hours for long-running workflows)
    # Override with STABILIZE_DEFAULT_TASK_TIMEOUT_S environment variable
    default_task_timeout_seconds: float = 14400.0  # 4 hours
    task_backoff_min_delay_ms: int = 1000
    task_backoff_max_delay_ms: int = 60000

    # Handler retry delay
    handler_retry_delay_seconds: float = 15.0
    stage_slot_recheck_max_seconds: float = 300.0

    # Processor settings
    poll_frequency_ms: int = 50
    max_workers: int = 10
    default_page_size: int = 100
    recover_on_start: bool = False
    recovery_interval_seconds: float = 0.0
    recovery_application: str | None = None
    recovery_max_age_hours: float = 24.0

    @classmethod
    def from_env(cls) -> HandlerConfig:
        """Load configuration from environment variables with defaults.

        All settings have sensible defaults that match previous hardcoded values,
        ensuring backward compatibility for existing deployments.

        Returns:
            HandlerConfig with values loaded from environment or defaults
        """
        return cls(
            # Concurrency retry settings
            concurrency_max_retries=int(os.getenv("STABILIZE_HANDLER_MAX_RETRIES", "3")),
            concurrency_min_delay_ms=int(os.getenv("STABILIZE_HANDLER_MIN_DELAY_MS", "100")),
            concurrency_max_delay_ms=int(os.getenv("STABILIZE_HANDLER_MAX_DELAY_MS", "1000")),
            concurrency_backoff_factor=float(os.getenv("STABILIZE_HANDLER_BACKOFF_FACTOR", "2.0")),
            concurrency_jitter=float(os.getenv("STABILIZE_HANDLER_JITTER", "0.25")),
            # Error handling retry settings (more aggressive for critical paths)
            error_handling_max_retries=int(os.getenv("STABILIZE_ERROR_MAX_RETRIES", "10")),
            error_handling_min_delay_ms=int(os.getenv("STABILIZE_ERROR_MIN_DELAY_MS", "25")),
            error_handling_max_delay_ms=int(os.getenv("STABILIZE_ERROR_MAX_DELAY_MS", "10000")),
            error_handling_backoff_factor=float(os.getenv("STABILIZE_ERROR_BACKOFF_FACTOR", "2.0")),
            error_handling_jitter=float(os.getenv("STABILIZE_ERROR_JITTER", "0.3")),
            # Stage wait retry settings
            max_stage_wait_retries=int(os.getenv("STABILIZE_MAX_STAGE_WAIT_RETRIES", "240")),
            signal_buffer_max=int(os.getenv("STABILIZE_SIGNAL_BUFFER_MAX", "1000")),
            # Task execution settings (4 hours default for long-running workflows)
            default_task_timeout_seconds=float(os.getenv("STABILIZE_DEFAULT_TASK_TIMEOUT_S", "14400")),
            task_backoff_min_delay_ms=int(os.getenv("STABILIZE_TASK_BACKOFF_MIN_MS", "1000")),
            task_backoff_max_delay_ms=int(os.getenv("STABILIZE_TASK_BACKOFF_MAX_MS", "60000")),
            # Handler retry delay
            handler_retry_delay_seconds=float(os.getenv("STABILIZE_HANDLER_RETRY_DELAY_S", "15")),
            stage_slot_recheck_max_seconds=float(os.getenv("STABILIZE_STAGE_SLOT_RECHECK_MAX_S", "300")),
            recover_on_start=os.getenv("STABILIZE_RECOVER_ON_START", "false").strip().lower() in ("1", "true", "yes"),
            recovery_interval_seconds=float(os.getenv("STABILIZE_RECOVERY_INTERVAL_SECONDS", "0")),
            recovery_application=os.getenv("STABILIZE_RECOVERY_APPLICATION") or None,
            recovery_max_age_hours=float(os.getenv("STABILIZE_RECOVERY_MAX_AGE_HOURS", "24")),
            # Processor settings
            poll_frequency_ms=int(os.getenv("STABILIZE_PROCESSOR_POLL_MS", "50")),
            max_workers=int(os.getenv("STABILIZE_PROCESSOR_MAX_WORKERS", "10")),
            default_page_size=int(os.getenv("STABILIZE_DEFAULT_PAGE_SIZE", "100")),
        )

    def get_backoff_config(self) -> BackoffConfig:
        """Get BackoffConfig for concurrency retries."""
        return BackoffConfig(
            min_delay_ms=self.concurrency_min_delay_ms,
            max_delay_ms=self.concurrency_max_delay_ms,
            factor=self.concurrency_backoff_factor,
            jitter=self.concurrency_jitter,
        )

    def get_error_handling_backoff_config(self) -> BackoffConfig:
        """Get BackoffConfig for error handling retries (more aggressive)."""
        return BackoffConfig(
            min_delay_ms=self.error_handling_min_delay_ms,
            max_delay_ms=self.error_handling_max_delay_ms,
            factor=self.error_handling_backoff_factor,
            jitter=self.error_handling_jitter,
        )

    def config_fingerprint(self) -> str:
        """Return deterministic hash of all field values.

        Used for tracking which configuration version was used for a workflow.
        This enables debugging and auditing of configuration drift.
        """
        # Create a deterministic string representation of all fields
        content = (
            f"HandlerConfig:"
            f"{self.concurrency_max_retries}:{self.concurrency_min_delay_ms}:"
            f"{self.concurrency_max_delay_ms}:{self.concurrency_backoff_factor}:"
            f"{self.concurrency_jitter}:{self.error_handling_max_retries}:"
            f"{self.error_handling_min_delay_ms}:{self.error_handling_max_delay_ms}:"
            f"{self.error_handling_backoff_factor}:{self.error_handling_jitter}:"
            f"{self.max_stage_wait_retries}:{self.default_task_timeout_seconds}:"
            f"{self.task_backoff_min_delay_ms}:{self.task_backoff_max_delay_ms}:"
            f"{self.handler_retry_delay_seconds}:{self.poll_frequency_ms}:"
            f"{self.max_workers}:{self.default_page_size}"
        )
        return hashlib.sha256(content.encode()).hexdigest()[:16]


# Singleton for default handler config (loaded lazily)
_default_handler_config: HandlerConfig | None = None


def env_settings_overridden(config: HandlerConfig) -> list[str]:
    """HandlerConfig fields set through STABILIZE_* that ``config`` gives a different value."""
    from dataclasses import fields

    from_env = HandlerConfig.from_env()
    defaults = HandlerConfig()
    return sorted(
        f.name
        for f in fields(HandlerConfig)
        if getattr(from_env, f.name) != getattr(defaults, f.name)
        and getattr(config, f.name) != getattr(from_env, f.name)
    )


def get_handler_config() -> HandlerConfig:
    """The HandlerConfig that the ``STABILIZE_*`` variables describe now.

    Returns:
        The instance of the previous call, unless a variable has changed since
    """
    global _default_handler_config
    current = HandlerConfig.from_env()
    if _default_handler_config != current:
        _default_handler_config = current
    return _default_handler_config


def reset_handler_config() -> None:
    """Reset the handler config singleton. Useful for testing."""
    global _default_handler_config
    _default_handler_config = None


@dataclass(frozen=True)
class BulkheadConfig:
    """Configuration for a single bulkhead.

    Attributes:
        max_concurrent: Maximum concurrent executions in this bulkhead
        max_queue_size: Maximum queued tasks waiting for execution
        timeout_seconds: Default timeout for bulkhead execution (4 hours)
    """

    max_concurrent: int = 5
    max_queue_size: int = 20
    timeout_seconds: float = 14400.0  # 4 hours for long-running workflows

    def config_fingerprint(self) -> str:
        """Return deterministic hash of all field values."""
        content = f"BulkheadConfig:{self.max_concurrent}:{self.max_queue_size}:{self.timeout_seconds}"
        return hashlib.sha256(content.encode()).hexdigest()[:16]


def _default_bulkheads() -> tuple[tuple[str, BulkheadConfig], ...]:
    """Create default bulkhead configurations as frozen tuple."""
    return (
        ("shell", BulkheadConfig(max_concurrent=5)),
        ("python", BulkheadConfig(max_concurrent=3)),
        ("http", BulkheadConfig(max_concurrent=10)),
        ("docker", BulkheadConfig(max_concurrent=3)),
        ("ssh", BulkheadConfig(max_concurrent=5)),
    )


@dataclass(frozen=True)
class ResilienceConfig:
    """Configuration for resilience patterns.

    This is a frozen (immutable) dataclass to ensure thread safety
    and enable configuration versioning.

    Attributes:
        bulkheads: Per-task-type bulkhead configurations (frozen tuple)
        default_bulkhead: The bulkhead shared by every task type without one of its own
        bulkhead_wait_seconds: Seconds a claimed task waits in its worker for a slot before it is re-queued
        circuit_failure_threshold: Failure rate at which a circuit opens, measured over its last
            circuit_window calls
        circuit_window: Number of calls a closed circuit looks back over; it opens no earlier than that many calls
        circuit_cooldown_seconds: Seconds to wait before testing recovery
        database_url: Database connection string (from MG_DATABASE_URL)
        config_version: Auto-generated version from config fingerprint
    """

    bulkheads: tuple[tuple[str, BulkheadConfig], ...] = field(default_factory=_default_bulkheads)
    default_bulkhead: BulkheadConfig = field(default_factory=BulkheadConfig)
    bulkhead_wait_seconds: float = 30.0
    circuit_failure_threshold: Fraction = field(default_factory=lambda: Fraction(5, 10))
    circuit_window: int = DEFAULT_WINDOW
    circuit_cooldown_seconds: float = 30.0
    circuit_cache_size: int = 1000
    database_url: str | None = None

    def get_bulkhead(self, task_type: str) -> BulkheadConfig | None:
        """Get bulkhead configuration for a task type.

        Args:
            task_type: The task type (e.g., "shell", "python")

        Returns:
            BulkheadConfig if configured, None otherwise.
        """
        for name, config in self.bulkheads:
            if name == task_type:
                return config
        return None

    def bulkheads_dict(self) -> dict[str, BulkheadConfig]:
        """Get bulkheads as a mutable dictionary.

        Returns a copy that can be modified without affecting this config.
        """
        return dict(self.bulkheads)

    def config_fingerprint(self) -> str:
        """Return deterministic hash of all field values.

        Used for tracking which configuration version was used for a workflow.
        """
        bulkhead_strs = [f"{name}:{cfg.config_fingerprint()}" for name, cfg in self.bulkheads]
        content = (
            f"ResilienceConfig:"
            f"{','.join(bulkhead_strs)}:"
            f"{self.circuit_failure_threshold}:"
            f"{self.circuit_cooldown_seconds}:"
            f"{self.circuit_cache_size}:"
            f"{self.database_url or 'None'}"
        )
        if self.default_bulkhead != BulkheadConfig() or self.bulkhead_wait_seconds != 30.0:
            content += f":{self.default_bulkhead.config_fingerprint()}:{self.bulkhead_wait_seconds}"
        if self.circuit_window != DEFAULT_WINDOW:
            content += f":window={self.circuit_window}"
        return hashlib.sha256(content.encode()).hexdigest()[:16]

    @classmethod
    def from_env(cls) -> ResilienceConfig:
        """Load configuration from environment variables.

        Returns a new frozen instance each time (immutable).

        Environment variables:
            MG_DATABASE_URL: Database connection string
            STABILIZE_BULKHEAD_{TYPE}_MAX_CONCURRENT: Max concurrent for the task type named TYPE
                in lower case, built in or not
            STABILIZE_BULKHEAD_DEFAULT_MAX_CONCURRENT: Max concurrent for the bulkhead shared by
                every task type without one of its own
            STABILIZE_BULKHEAD_WAIT_S: Seconds a claimed task waits in its worker for a slot
            STABILIZE_CIRCUIT_FAILURE_THRESHOLD: Failure rate to trip (0.0-1.0), in tenths
            STABILIZE_CIRCUIT_WINDOW: Number of calls the failure rate is measured over
            STABILIZE_CIRCUIT_COOLDOWN_SECONDS: Cooldown duration
        """
        limits = limits_from_env(os.environ)
        default_limit = limits.pop(DEFAULT, None)
        named = dict(_default_bulkheads())
        named.update({name: BulkheadConfig() for name in sorted(limits) if name not in named})
        bulkheads = tuple(
            (name, replace(config, max_concurrent=limits.get(name, config.max_concurrent)))
            for name, config in named.items()
        )
        default_bulkhead = BulkheadConfig() if default_limit is None else BulkheadConfig(max_concurrent=default_limit)

        # Parse failure threshold as fraction
        threshold_float = float(os.environ.get("STABILIZE_CIRCUIT_FAILURE_THRESHOLD", "0.5"))
        # Convert to fraction (e.g., 0.5 -> 5/10)
        threshold_int = int(threshold_float * 10)
        circuit_failure_threshold = Fraction(threshold_int, 10)

        return cls(
            bulkheads=bulkheads,
            default_bulkhead=default_bulkhead,
            bulkhead_wait_seconds=float(os.environ.get("STABILIZE_BULKHEAD_WAIT_S", "30")),
            circuit_failure_threshold=circuit_failure_threshold,
            circuit_window=window_from_env(os.environ),
            circuit_cooldown_seconds=float(os.environ.get("STABILIZE_CIRCUIT_COOLDOWN_SECONDS", "30")),
            circuit_cache_size=int(os.environ.get("STABILIZE_CIRCUIT_CACHE_SIZE", "1000")),
            database_url=os.environ.get("MG_DATABASE_URL"),
        )
