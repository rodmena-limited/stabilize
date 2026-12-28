"""CLI command implementations for Stabilize."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

from stabilize.cli.config import (
    apply_schema_override,
    build_db_url,
    configured_url,
    connection_params,
    engine_url,
    load_config,
    parse_db_url,
    validate_schema_name,
)
from stabilize.cli.driver import (
    PSYCOPG_DISTRIBUTIONS,
    announce_driver,
    describe_driver,
    import_psycopg,
    print_install_hint,
)
from stabilize.cli.migrate import mg_status, mg_up
from stabilize.cli.migrations import get_migrations
from stabilize.cli.prompt_text import PROMPT_TEXT
from stabilize.persistence.tenancy import (
    EVERY_TENANT,
    MODE_TENANCY,
    TenancyModeError,
    check_mode_admits,
    validate_tenant,
)
from stabilize.redaction import redact_db_url, redact_text

__all__ = [
    "announce_driver",
    "describe_driver",
    "import_psycopg",
    "mg_check_grants",
    "mg_status",
    "mg_up",
    "monitor",
    "prompt",
    "prune_signals",
]

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue


def prompt() -> None:
    """Output comprehensive documentation for AI coding agents."""
    print(PROMPT_TEXT)


def monitor_target(config: dict[str, Any]) -> tuple[str, str | None]:
    """The URL and schema the monitor reads, resolved as mg-up and the engine resolve them."""
    schema = config.get("schema")
    return build_db_url(config), validate_schema_name(schema) if schema else None


def resolve_cli_tenant(mode: str, tenant: str | None, all_tenants: bool) -> str | None:
    """The tenant a command works on: None means every tenant; '' is the single-tenant install."""
    if tenant is not None and all_tenants:
        print("Error: --tenant and --all-tenants exclude each other")
        sys.exit(1)
    if all_tenants:
        return None
    if tenant is not None:
        return validate_tenant(tenant)
    if mode == MODE_TENANCY:
        print(
            "Error: this schema is in tenancy mode; pass --tenant NAME to work on one tenant "
            "or --all-tenants for every one"
        )
        sys.exit(1)
    return ""


resolve_monitor_tenant = resolve_cli_tenant


def schema_mode(db_url: str) -> str:
    """The tenancy mode of the database a maintenance command targets, read before any part is built."""
    if db_url.startswith("sqlite"):
        import sqlite3

        from stabilize.persistence.connection import get_connection_manager
        from stabilize.persistence.sqlite.tenant_schema import ensure_tenant_schema, read_mode

        path = get_connection_manager()._parse_sqlite_path(db_url)
        conn = sqlite3.connect(path)
        try:
            ensure_tenant_schema(conn)
            return read_mode(conn)
        finally:
            conn.close()
    from stabilize.persistence.tenancy import postgres_mode

    psycopg = import_psycopg()
    with psycopg.connect(db_url) as conn:
        return str(postgres_mode(conn))


TENANT_TABLES = ("pipeline_executions", "processed_messages", "events")


def tenants_in(db_url: str) -> list[str]:
    """Every tenant with a row in one of the TENANT_TABLES that the database has."""
    if db_url.startswith("sqlite"):
        import sqlite3

        from stabilize.persistence.connection import get_connection_manager

        conn = sqlite3.connect(get_connection_manager()._parse_sqlite_path(db_url))
        try:
            return _tenants_of(conn, "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
        finally:
            conn.close()
    psycopg = import_psycopg()
    with psycopg.connect(db_url) as conn:
        return _tenants_of(conn, "SELECT to_regclass(%s)")


def _tenants_of(conn: Any, table_exists: str) -> list[str]:
    present = [table for table in TENANT_TABLES if (conn.execute(table_exists, (table,)).fetchone() or (None,))[0]]
    if not present:
        return []
    each = " UNION ".join(f"SELECT DISTINCT stabilize_tenant FROM {table}" for table in present)
    return sorted(str(row[0]) for row in conn.execute(each).fetchall())


def one_at_a_time(tenants: list[str]) -> Iterator[str]:
    """Each of *tenants*, with the SQLite files released after it: a process uses a file for one tenant at a time."""
    from stabilize.persistence.connection import get_connection_manager

    for tenant in tenants:
        yield tenant
        get_connection_manager().release_sqlite_tenants()


def reading_tenant(mode: str, watched: str | None) -> str:
    """The tenant the monitor's store and queue are built for; the every-tenant view needs a name in tenancy mode."""
    if watched is not None:
        return watched
    return EVERY_TENANT if mode == MODE_TENANCY else ""


def monitor(
    db_url: str | None,
    app_filter: str | None,
    refresh_interval: int,
    status_filter: str,
    config_path: Path | None = None,
    tenant: str | None = None,
    all_tenants: bool = False,
) -> None:
    """Launch the real-time monitoring dashboard."""
    from stabilize.monitor import run_monitor

    schema: str | None = None
    if db_url is not None and not db_url.startswith(("sqlite", "postgres")):
        print(f"Error: Unsupported database URL: {redact_db_url(db_url)}")
        print("Use sqlite:///path or postgres://...")
        sys.exit(1)
    if db_url is not None and db_url.startswith("sqlite"):
        mode = schema_mode(db_url)
    else:
        config = apply_schema_override(parse_db_url(db_url)) if db_url else load_config(config_path)
        db_url, schema = monitor_target(config)
        mode = schema_mode(configured_url(config))
    watched = resolve_monitor_tenant(mode, tenant, all_tenants)
    reader = reading_tenant(mode, watched)
    try:
        check_mode_admits(mode, reader)
    except TenancyModeError as exc:
        print(f"Error: {exc}")
        sys.exit(1)

    store: WorkflowStore
    queue: Queue | None = None
    if db_url.startswith("sqlite"):
        from stabilize.persistence.sqlite import SqliteWorkflowStore
        from stabilize.queue.sqlite import SqliteQueue

        store = SqliteWorkflowStore(db_url, create_tables=False, tenant=reader)
        try:
            queue = SqliteQueue(db_url, table_name="queue_messages", tenant=reader)
        except Exception:
            queue = None
    else:
        try:
            from stabilize.persistence.postgres import PostgresWorkflowStore
            from stabilize.queue import PostgresQueue

            store = PostgresWorkflowStore(db_url, schema=schema, tenant=reader)
            try:
                queue = PostgresQueue(db_url, schema=schema, tenant=reader)
            except Exception:
                queue = None
        except ModuleNotFoundError as exc:
            if exc.name not in PSYCOPG_DISTRIBUTIONS:
                raise
            print_install_hint()
            sys.exit(1)

    print(f"Connecting to {redact_db_url(db_url)}")
    run_monitor(
        store=store,
        queue=queue,
        app_filter=app_filter,
        refresh_interval=refresh_interval,
        status_filter=status_filter,
        tenant=watched,
        every_tenant=watched is None,
    )


def mg_check_grants(role: str, db_url: str | None = None, config_path: Path | None = None) -> None:
    """Report which engine tables *role* cannot SELECT, INSERT, UPDATE or DELETE."""
    from stabilize.cli.grants import check_role_grants, format_report, required_tables

    psycopg = import_psycopg()
    config = apply_schema_override(parse_db_url(db_url)) if db_url else load_config(config_path)
    schema = config.get("schema")
    if schema:
        schema = validate_schema_name(schema)
    tables = required_tables(get_migrations())
    if not tables:
        print("Error: no engine tables found in the shipped migrations; refusing to report on an empty set")
        sys.exit(2)

    params = connection_params(config)
    announce_driver(psycopg)
    try:
        with psycopg.connect(**params) as conn, conn.cursor() as cur:
            if not schema:
                cur.execute("SELECT current_schema()")
                row = cur.fetchone()
                schema = row[0] if row else None
            if not schema:
                print("Error: no current schema; pass ?schema= in the database URL")
                sys.exit(2)
            report = check_role_grants(cur, role, schema, tables)
    except psycopg.Error as e:
        print(f"Database error: {redact_text(str(e))}")
        sys.exit(2)

    if report is None:
        print(f"Error: role {role!r} does not exist")
        sys.exit(2)
    if report.control_failures:
        print("Error: the privilege check could not confirm a table owner's own access; the result would mean nothing")
        for failure in report.control_failures:
            print(f"  {failure}")
        sys.exit(2)
    for line in format_report(report):
        print(line)
    sys.exit(0 if report.complete else 1)


def prune_signals(
    db_url: str | None,
    include_active: bool = False,
    dry_run: bool = False,
    statuses: list[str] | None = None,
    tenant: str | None = None,
    all_tenants: bool = False,
) -> None:
    """Remove unconsumable WCP-24 persistent-signal buffers from stage contexts."""
    if db_url is None:
        print("Error: --db-url is required")
        print("Use sqlite:///path or postgres://...")
        sys.exit(1)
    db_url = engine_url(db_url)

    if statuses:
        scope = f"stages in {', '.join(statuses)}"
    elif include_active:
        scope = "all stages"
    else:
        scope = "completed stages"

    watched = resolve_cli_tenant(schema_mode(db_url), tenant, all_tenants)
    targets = tenants_in(db_url) if watched is None else [watched]
    if not targets:
        print("No tenant has rows; nothing to do")
        return
    for one in one_at_a_time(targets):
        _prune_signals_for(db_url, one, include_active, dry_run, statuses, scope)


def _prune_signals_for(
    db_url: str, tenant: str, include_active: bool, dry_run: bool, statuses: list[str] | None, scope: str
) -> None:
    from stabilize.persistence.factory import create_repository
    from stabilize.persistence.signal_scope import UnknownStatusError

    store = create_repository(db_url, create_tables=False, tenant=tenant)
    try:
        if dry_run:
            count = store.count_buffered_signal_stages(only_complete=not include_active, statuses=statuses)
            print(f"{count} stage row(s) in {scope} carry a _buffered_signals buffer")
            print("Re-run without --dry-run to strip them")
            return

        rows = store.cleanup_buffered_signals(only_complete=not include_active, statuses=statuses)
        print(f"Stripped _buffered_signals from {rows} stage row(s) in {scope}")
    except UnknownStatusError as e:
        print(f"Error: {e}")
        sys.exit(1)
    finally:
        close = getattr(store, "close", None)
        if close is not None:
            close()
