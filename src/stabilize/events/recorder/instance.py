"""The event recorders of this process, one for each tenant.

Provides get_event_recorder(), configure_event_recorder(), and
reset_event_recorder() for managing them.
"""

from __future__ import annotations

import logging
import threading
from typing import TYPE_CHECKING

from stabilize.events.recorder.context import event_context

if TYPE_CHECKING:
    from stabilize.events.recorder.composed import EventRecorder
    from stabilize.events.store.interface import EventStore
    from stabilize.models.workflow import PausedDetails

_event_recorder: EventRecorder | None = None
_recorders: dict[str | None, EventRecorder] = {}
_told_without_recorder: set[str] = set()
logger = logging.getLogger(__name__)

_recorder_lock = threading.Lock()


def get_event_recorder() -> EventRecorder | None:
    """Get the event recorder that was configured last, if any."""
    return _event_recorder


def configure_event_recorder(
    event_store: EventStore,
    publish_to_bus: bool = True,
) -> EventRecorder:
    """Configure the event recorder of the tenant of *event_store*.

    It replaces the recorder that the process had for this tenant. Recorders of other tenants stay.
    An event store without a ``tenant`` attribute takes the events of every tenant and replaces all recorders.

    Args:
        event_store: Store for persisting events.
        publish_to_bus: Whether to publish events to the bus.

    Returns:
        The configured event recorder.
    """
    from stabilize.events.recorder.composed import EventRecorder

    global _event_recorder, _recorders
    recorder = EventRecorder(event_store, publish_to_bus=publish_to_bus)
    tenant = recorded_tenant(recorder)
    with _recorder_lock:
        _recorders = {tenant: recorder} if tenant is None else {**_recorders, tenant: recorder}
        _event_recorder = recorder
        _told_without_recorder.discard(tenant or "")
    return recorder


def reset_event_recorder() -> None:
    """Remove the event recorders of all tenants (for testing)."""
    global _event_recorder, _recorders
    with _recorder_lock:
        _event_recorder = None
        _recorders = {}
        _told_without_recorder.clear()


def tenants_with_recorder() -> tuple[str | None, ...]:
    """The tenants whose events this process stores, in the order of their first recorder; None stands for all."""
    return tuple(_recorders)


def recorded_tenant(recorder: EventRecorder) -> str | None:
    """The tenant whose events *recorder* stores; None when its event store knows no tenants."""
    tenant = getattr(getattr(recorder, "_event_store", None), "tenant", None)
    return tenant if isinstance(tenant, str) else None


def recorder_for(tenant: str) -> EventRecorder | None:
    """The recorder of the given tenant, else the one that records every tenant, else None.

    The first call for a tenant without a recorder logs a warning when other tenants have one.
    """
    recorders = _recorders
    name = tenant or ""
    recorder = recorders.get(name) or recorders.get(None)
    if recorder is None and recorders:
        _tell_without_recorder(name)
    return recorder


def _tell_without_recorder(tenant: str) -> None:
    with _recorder_lock:
        if tenant in _told_without_recorder:
            return
        _told_without_recorder.add(tenant)
    logger.warning(
        "The events of tenant %r are not stored: this process has an event recorder for another tenant only. "
        "Call configure_event_sourcing with an event store of this tenant.",
        tenant,
    )


def record_workflow_paused_for(tenant: str, workflow_id: str, paused: PausedDetails) -> None:
    recorder = recorder_for(tenant)
    if recorder is not None:
        with event_context(workflow_id):
            recorder.record_workflow_paused(
                workflow_id=workflow_id,
                paused_by=paused.paused_by,
                pause_time=paused.pause_time,
                source_handler="WorkflowStore.pause",
            )


def record_workflow_resumed_for(
    tenant: str, workflow_id: str, paused: PausedDetails | None, source_handler: str
) -> None:
    recorder = recorder_for(tenant)
    if recorder is not None:
        with event_context(workflow_id):
            recorder.record_workflow_resumed(
                workflow_id=workflow_id,
                resume_time=paused.resume_time if paused else None,
                paused_ms=paused.paused_ms if paused else None,
                source_handler=source_handler,
            )
