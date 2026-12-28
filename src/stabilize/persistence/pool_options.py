"""Caller-supplied options for PostgreSQL connection pools."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

from stabilize.persistence.pool_recovery import DEFAULT_RECONNECT_TIMEOUT, validate_reconnect_timeout

if TYPE_CHECKING:
    from collections.abc import Callable

DEFAULT_MIN_SIZE = 5
DEFAULT_MAX_SIZE = 15

DEFAULT_HEALTH_TIMEOUT_SECONDS = 2.0


@dataclass(frozen=True)
class PoolOptions:
    """Options applied when a PostgreSQL pool is created.

    ``lock_timeout`` (30 s by default), ``statement_timeout`` and
    ``idle_in_transaction_session_timeout`` (both unset by default) are seconds,
    sent as libpq ``options`` when a connection is opened. A value the caller
    set for the same setting in ``connect_kwargs["options"]`` or in the DSN's
    ``options`` is kept. ``None`` leaves the server default. A statement that
    exceeds ``lock_timeout`` fails with SQLSTATE 55P03 and its message is
    redelivered.

    ``worker_id`` names this process among the consumers of a queue, and at most
    one live process may use a given id for a queue table and tenant (a
    supervisor's program slot, a systemd unit). The pool's sessions then carry
    the id and this process's incarnation in ``application_name``, the queue
    records the id and the incarnation on each message it leases, and a processor that starts
    releases the leases whose holder has no session any more. It needs the ``locked_by`` column on the queue table
    and the engine's own ``application_name``.

    ``acquire_timeout`` bounds how long a borrow waits for a free connection.
    psycopg_pool's own default is 30s, which is the latency an unreachable
    database imposes on every borrow, including a health check.

    Pools are keyed by connection string AND by these options, so two callers
    asking for different options get different pools rather than silently
    sharing whichever was created first.

    ``configure`` runs once per new connection and must leave that connection
    outside a transaction: psycopg_pool discards any connection a configure
    callback leaves INTRANS, so a callback issuing ``SET`` without a commit
    destroys every connection and borrows then fail with PoolTimeout. Call
    ``conn.commit()``, or set ``conn.autocommit = True`` first.

    ``check`` and ``reset`` are psycopg_pool's: ``check`` runs each time a
    connection is handed out, ``reset`` each time one is returned.
    ``max_idle`` is the seconds an idle connection above ``min_size`` is kept
    (psycopg_pool's default is 600).

    ``reconnect_timeout`` is the length in seconds of one series of connection
    attempts while PostgreSQL is away. The attempts of a series follow each
    other after 1, 2, 4, 8 s and so on, and the next series begins when one ends.

    ``on_borrow`` runs on the connection each time the engine borrows one,
    before any engine statement, for reads and transactions alike. It must
    leave the connection outside a transaction, as ``configure`` must; a
    session-level setting made there lasts for the whole borrow, and
    ``reset`` can clear it when the connection is returned. Engine threads
    and executor jobs run in a copy of the contextvars context of the code
    that started them, so ``on_borrow`` can read the caller's context.
    """

    min_size: int = DEFAULT_MIN_SIZE
    max_size: int = DEFAULT_MAX_SIZE
    acquire_timeout: float | None = None
    connect_kwargs: dict[str, Any] = field(default_factory=dict)
    configure: Callable[[Any], None] | None = None
    check: Callable[[Any], None] | None = None
    max_idle: float | None = None
    on_borrow: Callable[[Any], None] | None = None
    reset: Callable[[Any], None] | None = None
    tenant_setting: str | None = None
    audit_key: bytes | None = None
    lock_timeout: float | None = 30.0
    statement_timeout: float | None = None
    idle_in_transaction_session_timeout: float | None = None
    worker_id: str | None = None
    reconnect_timeout: float = DEFAULT_RECONNECT_TIMEOUT

    def __post_init__(self) -> None:
        from stabilize.persistence.pool_timeouts import TIMEOUT_SETTINGS, validate_timeout
        from stabilize.persistence.worker_tag import validate_worker_id

        for name in TIMEOUT_SETTINGS:
            validate_timeout(name, getattr(self, name))
        validate_worker_id(self.worker_id)
        validate_reconnect_timeout(self.reconnect_timeout)
        if self.max_idle is not None and (
            isinstance(self.max_idle, bool) or not isinstance(self.max_idle, (int, float)) or not self.max_idle > 0
        ):
            raise ValueError(f"max_idle must be a positive number of seconds, not {self.max_idle!r}")
        if self.tenant_setting is not None:
            from stabilize.persistence.tenancy import validate_tenant_setting

            validate_tenant_setting(self.tenant_setting)
        if self.audit_key is not None and not isinstance(self.audit_key, bytes):
            raise ValueError("audit_key must be bytes")

    def key(self) -> tuple[Any, ...]:
        """A hashable identity for pool sharing."""
        return (
            self.min_size,
            self.max_size,
            self.acquire_timeout,
            tuple(sorted(self.connect_kwargs.items())),
            _identity(self.configure),
            _identity(self.check),
            self.max_idle,
            _identity(self.on_borrow),
            _identity(self.reset),
            self.tenant_setting,
            self.audit_key,
            self.lock_timeout,
            self.statement_timeout,
            self.idle_in_transaction_session_timeout,
            self.worker_id,
            self.reconnect_timeout,
        )


def _identity(callback: Callable[[Any], None] | None) -> int | None:
    return id(callback) if callback is not None else None


DEFAULT_POOL_OPTIONS = PoolOptions()


_SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")

_KV_OPTIONS_RE = re.compile(r"(?i)(?:^|\s)options\s*=")


def validate_schema_name(schema: str) -> str:
    """Validate a schema name before it reaches a connection option string."""
    if not _SCHEMA_NAME_RE.match(schema) or len(schema) > 63:
        raise ValueError(
            f"Invalid schema name {schema!r}: expected a plain PostgreSQL identifier "
            "(letters, digits, underscore; max 63 chars)"
        )
    return schema


def dsn_sets_options(connection_string: str | None) -> bool:
    """Whether *connection_string* already carries a libpq ``options`` value.

    A psycopg keyword argument BEATS the conninfo, so a schema= that ignored
    this would silently replace the caller's own search_path rather than defer
    to it. Covers both DSN spellings: a URL query parameter and a
    keyword/value string.
    """
    if not connection_string:
        return False
    if "://" in connection_string:
        return "options" in parse_qs(urlsplit(connection_string).query)
    return bool(_KV_OPTIONS_RE.search(connection_string))


def with_schema(
    options: PoolOptions | None,
    schema: str | None,
    connection_string: str | None = None,
) -> PoolOptions | None:
    """Return *options* with a search_path for *schema* merged in.

    Delivered as a libpq connect option rather than by schema-qualifying every
    statement: the queries stay as written, and pools are keyed by options, so
    two schemas get two pools instead of silently sharing one.

    A caller who already set their own ``options`` keeps it, whether they set
    it in PoolOptions.connect_kwargs or in the DSN itself. Both are deliberate
    and neither is second-guessed.
    """
    if schema is None:
        return options
    validate_schema_name(schema)
    base = options or PoolOptions()
    if "options" in base.connect_kwargs or dsn_sets_options(connection_string):
        return options
    merged = dict(base.connect_kwargs)
    merged["options"] = f"-c search_path={schema}"
    return replace(base, connect_kwargs=merged)
