"""Streaming surface for live workflow progress (agentic ergonomics).

LangGraph exposes ``stream``/``astream`` to feed live values, state updates,
and LLM tokens to a caller. Stabilize already has the plumbing — an
event-sourced log plus a thread-safe :class:`~stabilize.events.bus.EventBus`
— so this module only adds the missing consumer surface:

- :func:`emit_progress` lets a task push a custom progress event (a step
  narration, an LLM token chunk, a percentage) from inside ``execute``.
- :class:`WorkflowStream` lets a caller consume a workflow's events, either
  live or by replaying the durable log, or both (replay history, then follow
  live) — all additive and opt-in. The bus carries the events of this process.
  With an event store, ``follow`` also yields what other processes stored.

Nothing here changes existing behavior: workflows that never call
``emit_progress`` and callers that never open a ``WorkflowStream`` are
unaffected.
"""

from __future__ import annotations

import contextlib
import logging
import queue as _queue
import time
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, ClassVar, Self

from stabilize.events.base import EntityType, Event, EventType
from stabilize.events.bus import SubscriptionMode, get_event_bus
from stabilize.events.catch_up import LONGEST_SECONDS_UNREAD, CatchUp
from stabilize.events.recorder.instance import recorder_for
from stabilize.persistence.tenancy import current_tenant
from stabilize.tasks.handles import current_engine, is_in_memory

if TYPE_CHECKING:
    from collections.abc import Iterator

    from stabilize.events.recorder import EventRecorder
    from stabilize.events.store.interface import EventStore
    from stabilize.models.stage import StageExecution

logger = logging.getLogger(__name__)

FIRST_POLL_SECONDS = 0.1


@dataclass
class StreamItem:
    """One item yielded by a :class:`WorkflowStream`."""

    event_type: str
    entity_type: str
    entity_id: str
    workflow_id: str
    data: dict[str, Any]
    sequence: int
    source: str  # "replay" or "live"

    @classmethod
    def from_event(cls, event: Event, source: str) -> StreamItem:
        return cls(
            event_type=event.event_type.value,
            entity_type=event.entity_type.value,
            entity_id=event.entity_id,
            workflow_id=event.workflow_id,
            data=dict(event.data),
            sequence=event.sequence,
            source=source,
        )


def emit_progress(
    stage: StageExecution,
    message: str = "",
    *,
    recorder: EventRecorder | None = None,
    durable: bool = True,
    **data: Any,
) -> None:
    """Emit a custom progress event for a running stage.

    Stores a CUSTOM event carrying ``message`` and any extra keyword data in the
    event store when event sourcing is configured, and publishes it to the event
    bus. Without event sourcing it is published to the bus only, which reaches the
    streams of this process. An event that cannot be stored is logged and
    published, and the task goes on.

    Args:
        stage: The stage emitting progress (must have an execution).
        message: Human-readable progress line.
        recorder: The recorder to store the event with, instead of the configured one. Its errors are raised.
        durable: False publishes to the bus only. Storing takes a database write for each event, which is too
            much for each token of a model's answer.
        **data: Extra structured fields (e.g. token="...", percent=42).
    """
    workflow_id = stage.execution.id
    payload: dict[str, Any] = {"message": message, "stage_ref_id": stage.ref_id}
    payload.update(data)
    event = Event(
        event_type=EventType.CUSTOM,
        entity_type=EntityType.STAGE,
        entity_id=stage.id,
        workflow_id=workflow_id,
        data=payload,
    )
    if recorder is not None:
        recorder._record(event)
        return
    tenant = current_tenant() or stage.execution.tenant
    if not (durable and _stored(event, tenant)):
        get_event_bus().publish(replace(event, tenant=tenant))


def _stored(event: Event, tenant: str) -> bool:
    """Record the event with the recorder of the tenant; True when that also published it."""
    recorder = recorder_for(tenant)
    if recorder is None or (current_engine() is not None and is_in_memory(recorder._event_store)):
        return False
    try:
        recorder._record(event)
    except Exception as error:
        logger.warning("The progress event of stage %s was not stored: %s", event.entity_id, error)
        return False
    return recorder._publish_to_bus


class WorkflowStream:
    """Consume a workflow's events live and/or from the durable log.

    Example (live follow until the workflow ends)::

        stream = WorkflowStream(execution_id, event_store=store)
        for item in stream.follow():
            print(item.event_type, item.data.get("message", ""))

    Example (callback form, non-blocking)::

        stream = WorkflowStream(execution_id)
        stream.on_event(lambda item: print(item))
        ...  # run the workflow
        stream.close()
    """

    _TERMINAL_EVENTS: ClassVar[set[str]] = {
        EventType.WORKFLOW_COMPLETED.value,
        EventType.WORKFLOW_FAILED.value,
        EventType.WORKFLOW_CANCELED.value,
    }

    def __init__(
        self,
        execution_id: str,
        event_store: EventStore | None = None,
        subscription_id: str | None = None,
        tenant: str | None = None,
    ) -> None:
        """Stream one workflow's events, live from the bus and replayed from the store.

        Args:
        execution_id: Workflow to stream.
        event_store: Optional durable store for replaying history. Required
            for :meth:`replay`; live streaming works without it.
        subscription_id: Bus subscription id (defaults to a per-instance id).
        tenant: The workflow's tenant; live events of another tenant are not
            passed. Defaults to the event store's tenant, else the tenant bound
            to the calling thread.
        """
        self.execution_id = execution_id
        self._event_store = event_store
        if tenant is not None:
            self._tenant = tenant
        elif event_store is not None:
            self._tenant = getattr(event_store, "tenant", "") or ""
        else:
            self._tenant = current_tenant()
        self._sub_id = subscription_id or f"stream-{id(self)}-{execution_id}"
        self._subscribed = False

    # ---- History ----

    def replay(self) -> Iterator[StreamItem]:
        """Yield all durably-recorded events for this workflow, in order."""
        if self._event_store is None:
            raise ValueError("replay() requires an event_store")
        for event in self._event_store.get_events_for_workflow(self.execution_id):
            yield StreamItem.from_event(event, source="replay")

    # ---- Live ----

    def on_event(self, callback: Any, *, mode: SubscriptionMode = SubscriptionMode.SYNC) -> None:
        """Register a callback invoked with each live :class:`StreamItem` of this process.

        Non-blocking. Call :meth:`close` to unsubscribe. Events of other processes reach :meth:`follow` only.
        """
        bus = get_event_bus()

        def _handler(event: Event) -> None:
            callback(StreamItem.from_event(event, source="live"))

        bus.subscribe(self._sub_id, _handler, workflow_filter=self.execution_id, mode=mode, tenant=self._tenant)
        self._subscribed = True

    def follow(self, include_history: bool = False, timeout: float | None = None) -> Iterator[StreamItem]:
        """Yield events for this workflow as they occur, until it ends.

        With an event store, the stored events of every process are yielded within a second of their
        commit, each of them once. Without one, only the events of this process are.

        Args:
            include_history: First replay the durable log (requires an
                event_store), then continue live.
            timeout: Stop after this many seconds of no new events (None waits
                indefinitely, but always stops on a workflow-terminal event).
        """
        live_q: _queue.Queue[Event] = _queue.Queue()
        get_event_bus().subscribe(
            self._sub_id, live_q.put, workflow_filter=self.execution_id, mode=SubscriptionMode.SYNC, tenant=self._tenant
        )
        self._subscribed = True

        try:
            for source, event in self._events(live_q, include_history, timeout):
                item = StreamItem.from_event(event, source=source)
                yield item
                if item.event_type in self._TERMINAL_EVENTS:
                    return
        finally:
            self.close()

    def _events(
        self, live_q: _queue.Queue[Event], include_history: bool, timeout: float | None
    ) -> Iterator[tuple[str, Event]]:
        if self._event_store is None:
            while True:
                try:
                    yield "live", live_q.get(timeout=timeout or None)
                except _queue.Empty:
                    return

        stored = CatchUp(self._event_store, self.execution_id)
        if include_history:
            for event in stored.history():
                yield "replay", event
        else:
            stored.skip_history()

        pause = FIRST_POLL_SECONDS
        heard_at = time.monotonic()
        while self._subscribed:
            left = None if not timeout else heard_at + timeout - time.monotonic()
            if left is not None and left <= 0:
                return
            try:
                told = live_q.get(timeout=pause if left is None else min(pause, left))
            except _queue.Empty:
                told = None
            pause = min(pause * 2, LONGEST_SECONDS_UNREAD)
            for event in stored.new_events(told):
                yield "live", event
                pause = FIRST_POLL_SECONDS
                heard_at = time.monotonic()

    def close(self) -> None:
        """Unsubscribe from the live event bus."""
        if self._subscribed:
            with contextlib.suppress(Exception):
                get_event_bus().unsubscribe(self._sub_id)
            self._subscribed = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
