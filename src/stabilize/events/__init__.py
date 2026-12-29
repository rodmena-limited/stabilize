"""Event sourcing for Stabilize.

This module provides event sourcing capabilities for the Stabilize workflow engine.
Events become the source of truth, enabling:
- Full audit trail of all state changes
- Time-travel debugging (query state at any point)
- Event replay for state reconstruction
- Rich subscriptions for external integrations

Quick Start:
    from stabilize.events import (
        configure_event_sourcing,
        SqliteEventStore,
        get_event_bus,
        EventType,
    )

    # 1. Setup event sourcing
    event_store = SqliteEventStore("sqlite:///app.db", create_tables=True)
    configure_event_sourcing(event_store)

    # 2. Subscribe to events
    bus = get_event_bus()
    bus.subscribe("logger", lambda e: print(f"Event: {e.event_type.value}"))

    # 3. Run workflows - events are recorded automatically

    # 4. Query history
    from stabilize.events import EventReplayer
    replayer = EventReplayer(event_store)
    state = replayer.rebuild_workflow_state(workflow.id)
"""

# Base types
from __future__ import annotations

from stabilize.events.base import (
    EntityType,
    Event,
    EventMetadata,
    EventMigrator,
    EventType,
    create_stage_event,
    create_task_event,
    create_workflow_event,
    get_event_migrator,
    reset_event_migrator,
)

# Event bus (in-process pub/sub)
from stabilize.events.bus import (
    EventBus,
    EventBusStats,
    Subscription,
    SubscriptionMode,
    configure_event_bus,
    get_event_bus,
    reset_event_bus,
)

# Projections
from stabilize.events.projections import (
    Projection,
    StageMetrics,
    StageMetricsProjection,
    TimelineEntry,
    WorkflowTimeline,
    WorkflowTimelineProjection,
)

# Event recorder
from stabilize.events.recorder import (
    EventRecorder,
    configure_event_recorder,
    get_event_metadata,
    get_event_recorder,
    reset_event_recorder,
    set_event_context,
)
from stabilize.events.recorder.instance import tenants_with_recorder

# Replay
from stabilize.events.replay import EventReplayer, ReplayResult, WorkflowState

# Snapshots
from stabilize.events.snapshots import Snapshot, SnapshotPolicy, SnapshotStore

# Event store
from stabilize.events.store import (
    AppendResult,
    EventQuery,
    EventStore,
    SqliteEventStore,
)

# Subscriptions
from stabilize.events.store.retention import SubscriptionBehindError
from stabilize.events.subscriptions import DurableSubscription, SubscriptionManager

__all__ = [
    "AppendResult",
    # Subscriptions
    "DurableSubscription",
    "EntityType",
    # Base types
    "Event",
    # Event bus
    "EventBus",
    "EventBusStats",
    "EventMetadata",
    "EventMigrator",
    "EventQuery",
    # Event recorder
    "EventRecorder",
    # Replay
    "EventReplayer",
    # Event store
    "EventStore",
    "EventType",
    # Projections
    "Projection",
    "ReplayResult",
    # Snapshots
    "Snapshot",
    "SnapshotPolicy",
    "SnapshotStore",
    "SqliteEventStore",
    "StageMetrics",
    "StageMetricsProjection",
    "Subscription",
    "SubscriptionBehindError",
    "SubscriptionManager",
    "SubscriptionMode",
    "TimelineEntry",
    "WorkflowState",
    "WorkflowTimeline",
    "WorkflowTimelineProjection",
    "configure_event_bus",
    "configure_event_recorder",
    # Configuration
    "configure_event_sourcing",
    "create_stage_event",
    "create_task_event",
    "create_workflow_event",
    "get_event_bus",
    "get_event_metadata",
    "get_event_migrator",
    "get_event_recorder",
    "reset_event_bus",
    "reset_event_migrator",
    "reset_event_recorder",
    "set_event_context",
]

# PostgreSQL support is optional
try:
    from stabilize.events.store.postgres import PostgresEventStore

    __all__ += ["PostgresEventStore"]
except ImportError:
    pass


def configure_event_sourcing(
    event_store: EventStore,
    publish_to_bus: bool = True,
    bus_max_workers: int = 4,
) -> EventRecorder:
    """One-line setup for event sourcing.

    This configures both the event bus and event recorder,
    setting up the global instances for use throughout the application.

    A process that runs several tenants calls it once for each of them. The event bus of the
    first tenant and its subscriptions stay for the tenants that follow, and for a further call
    with a tenant that has a recorder already.

    Args:
        event_store: The event store for persisting events.
        publish_to_bus: Whether to publish events to the bus.
        bus_max_workers: Maximum workers for async bus handlers. The bus of a tenant before keeps its own.

    Returns:
        The configured EventRecorder.

    Example:
        from stabilize.events import configure_event_sourcing, SqliteEventStore

        event_store = SqliteEventStore("sqlite:///app.db", create_tables=True)
        recorder = configure_event_sourcing(event_store)
    """
    tenant = getattr(event_store, "tenant", None)
    if not isinstance(tenant, str) or not set(tenants_with_recorder()) - {None}:
        configure_event_bus(max_workers=bus_max_workers)

    return configure_event_recorder(event_store, publish_to_bus=publish_to_bus)
