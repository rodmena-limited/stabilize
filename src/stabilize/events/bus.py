"""In-process event bus for pub/sub.

Provides thread-safe event publishing and subscription
with support for filtering by event type and entity type.
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any

from stabilize.persistence.tenancy import ALL_TENANTS, current_tenant
from stabilize.threads import in_context

if TYPE_CHECKING:
    from collections.abc import Callable

    from stabilize.events.base import EntityType, Event, EventType

logger = logging.getLogger(__name__)


class SubscriptionMode(Enum):
    """How a subscription processes events."""

    SYNC = "sync"  # Block until processed
    ASYNC = "async"  # Fire and forget (thread pool)


def _tenant_of_this_process() -> str:
    from stabilize.events.recorder.instance import tenants_with_recorder

    return next(iter(tenants_with_recorder()), None) or ""


def _tenant_configured_last() -> str | None:
    from stabilize.events.recorder.instance import get_event_recorder, recorded_tenant

    recorder = get_event_recorder()
    return None if recorder is None else recorded_tenant(recorder)


@dataclass
class Subscription:
    """A subscription to events.

    Subscribers can filter by:
    - event_types: Only specific event types
    - entity_types: Only specific entity types
    - workflow_id: Only events for a specific workflow
    - tenant: Only events of this tenant; None is the tenant that got the first event recorder of this process
    """

    id: str
    handler: Callable[[Event], Any]
    event_types: set[EventType] | None = None  # None = all
    entity_types: set[EntityType] | None = None  # None = all
    workflow_filter: str | None = None  # Specific workflow ID
    mode: SubscriptionMode = SubscriptionMode.SYNC
    enabled: bool = True
    tenant: str | None = None
    told_about_tenants: bool = False

    def is_for_tenant(self, event: Event) -> bool:
        """Whether the event belongs to the tenant this subscription is for."""
        if self.tenant == ALL_TENANTS:
            return True
        return (event.tenant or "") == (_tenant_of_this_process() if self.tenant is None else self.tenant)

    def matches(self, event: Event) -> bool:
        """Check if this subscription should receive the event, whatever tenant it belongs to."""
        if not self.enabled:
            return False

        if self.event_types is not None and event.event_type not in self.event_types:
            return False

        if self.entity_types is not None and event.entity_type not in self.entity_types:
            return False

        return not (self.workflow_filter is not None and event.workflow_id != self.workflow_filter)


@dataclass
class EventBusStats:
    """Statistics for the event bus."""

    events_published: int = 0
    events_delivered: int = 0
    errors: int = 0
    subscriptions_active: int = 0
    async_fallbacks: int = 0


class EventBus:
    """Thread-safe in-process event bus.

    Supports:
    - Sync and async subscription modes
    - Filtering by event type, entity type, and workflow
    - Error isolation (one handler failure doesn't affect others)
    - Statistics tracking
    """

    def __init__(
        self,
        max_workers: int = 4,
        error_handler: Callable[[str, Event, Exception], None] | None = None,
    ) -> None:
        """Initialize the event bus.

        Args:
            max_workers: Maximum worker threads for async handlers.
            error_handler: Optional global error handler.
        """
        self._subscriptions: dict[str, Subscription] = {}
        self._lock = threading.RLock()
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        # Per-subscription FIFO queues for ASYNC delivery. A shared pool with
        # one task per event gives no ordering; each subscription instead
        # drains its own queue with at most one worker at a time, preserving
        # publish order per subscriber while still sharing the pool.
        self._async_pending: dict[str, deque[tuple[Subscription, Event]]] = {}
        self._async_draining: set[str] = set()
        self._error_handler = error_handler
        self._stats = EventBusStats()
        self._shutdown = False

    def subscribe(
        self,
        subscription_id: str,
        handler: Callable[[Event], Any],
        event_types: set[EventType] | None = None,
        entity_types: set[EntityType] | None = None,
        workflow_filter: str | None = None,
        mode: SubscriptionMode = SubscriptionMode.SYNC,
        tenant: str | None = None,
    ) -> None:
        """Subscribe to the events of one tenant.

        Args:
            subscription_id: Unique identifier for this subscription.
            handler: Callable that receives events.
            event_types: Only receive these event types (None = all).
            entity_types: Only receive events for these entity types (None = all).
            workflow_filter: Only receive events for this workflow ID.
            mode: SYNC (blocking) or ASYNC (fire-and-forget).
            tenant: Whose events to receive, or ``"*"`` for those of all tenants. Without one it is the tenant
                bound to the calling thread, which is the case inside a task or a handler. Elsewhere it is the
                tenant whose event recorder was configured last, and for a subscription made before any recorder
                the tenant of the first one. An event that is held back for its tenant is logged once for each
                subscription that did not name one.
        """
        with self._lock:
            self._subscriptions[subscription_id] = Subscription(
                id=subscription_id,
                handler=handler,
                event_types=event_types,
                entity_types=entity_types,
                workflow_filter=workflow_filter,
                mode=mode,
                tenant=tenant if tenant is not None else current_tenant() or _tenant_configured_last(),
                told_about_tenants=tenant is not None,
            )
            self._stats.subscriptions_active = len(self._subscriptions)

    def unsubscribe(self, subscription_id: str) -> bool:
        """Unsubscribe from events.

        Args:
            subscription_id: The subscription to remove.

        Returns:
            True if subscription was found and removed.
        """
        with self._lock:
            if subscription_id in self._subscriptions:
                del self._subscriptions[subscription_id]
                self._stats.subscriptions_active = len(self._subscriptions)
                return True
            return False

    def enable_subscription(self, subscription_id: str) -> None:
        """Enable a subscription."""
        with self._lock:
            if subscription_id in self._subscriptions:
                self._subscriptions[subscription_id].enabled = True

    def disable_subscription(self, subscription_id: str) -> None:
        """Disable a subscription without removing it."""
        with self._lock:
            if subscription_id in self._subscriptions:
                self._subscriptions[subscription_id].enabled = False

    def publish(self, event: Event) -> None:
        """Publish an event to all matching subscribers.

        Sync handlers are called in the current thread.
        Async handlers are submitted to the thread pool.

        Args:
            event: The event to publish.
        """
        if self._shutdown:
            logger.warning("Event bus is shutdown, ignoring event: %s", event.event_id)
            return

        with self._lock:
            self._stats.events_published += 1
            subscriptions = list(self._subscriptions.values())

        for subscription in subscriptions:
            if not subscription.matches(event):
                continue
            if not subscription.is_for_tenant(event):
                self._tell_about_tenants(subscription)
            elif subscription.mode == SubscriptionMode.SYNC:
                self._deliver_sync(subscription, event)
            else:
                self._deliver_async(subscription, event)

    def _tell_about_tenants(self, subscription: Subscription) -> None:
        with self._lock:
            told, subscription.told_about_tenants = subscription.told_about_tenants, True
        if not told:
            logger.warning(
                "Subscription %s named no tenant, and an event of another tenant than its own was held back. "
                'Pass tenant="<name>", or tenant="*" for the events of all tenants.',
                subscription.id,
            )

    def publish_batch(self, events: list[Event]) -> None:
        """Publish multiple events."""
        for event in events:
            self.publish(event)

    def _deliver_sync(self, subscription: Subscription, event: Event) -> None:
        """Deliver event synchronously."""
        try:
            subscription.handler(event)
            with self._lock:
                self._stats.events_delivered += 1
        except Exception as e:
            self._handle_error(subscription.id, event, e)

    def _deliver_async(self, subscription: Subscription, event: Event) -> None:
        """Deliver event asynchronously, preserving per-subscriber order.

        Events for one subscription are appended to its FIFO queue; a single
        drain task per subscription processes the queue until empty, so a
        subscriber never observes e.g. TASK_COMPLETED before TASK_STARTED
        merely because two pool threads raced.
        """
        with self._lock:
            queue = self._async_pending.setdefault(subscription.id, deque())
            queue.append((subscription, event))
            if subscription.id in self._async_draining:
                return  # the active drain task will deliver it in order
            self._async_draining.add(subscription.id)

        def _drain() -> None:
            while True:
                with self._lock:
                    pending = self._async_pending.get(subscription.id)
                    if not pending:
                        self._async_draining.discard(subscription.id)
                        self._async_pending.pop(subscription.id, None)
                        return
                    receiver, next_event = pending.popleft()
                try:
                    receiver.handler(next_event)
                    with self._lock:
                        self._stats.events_delivered += 1
                except Exception as e:
                    self._handle_error(subscription.id, next_event, e)

        try:
            self._executor.submit(in_context(_drain))
        except RuntimeError:
            # Executor shut down — fall back to sync draining
            logger.warning(
                "Thread pool unavailable for async delivery to %s, falling back to sync",
                subscription.id,
            )
            with self._lock:
                self._stats.async_fallbacks += 1
            _drain()

    def _handle_error(self, subscription_id: str, event: Event, error: Exception) -> None:
        """Handle a handler error."""
        with self._lock:
            self._stats.errors += 1

        logger.error(
            "Error in event handler %s for event %s: %s",
            subscription_id,
            event.event_id,
            error,
        )

        if self._error_handler:
            try:
                self._error_handler(subscription_id, event, error)
            except Exception:
                logger.exception("Error in error handler")

    def on_error(self, handler: Callable[[str, Event, Exception], None]) -> Callable[[str, Event, Exception], None]:
        """Set or replace the global error handler.

        Args:
            handler: Callable(subscription_id, event, error)

        Returns:
            The handler (for use as decorator).
        """
        self._error_handler = handler
        return handler

    @property
    def stats(self) -> EventBusStats:
        """Get current statistics."""
        with self._lock:
            return EventBusStats(
                events_published=self._stats.events_published,
                events_delivered=self._stats.events_delivered,
                errors=self._stats.errors,
                subscriptions_active=self._stats.subscriptions_active,
                async_fallbacks=self._stats.async_fallbacks,
            )

    def get_subscriptions(self) -> list[str]:
        """Get list of subscription IDs."""
        with self._lock:
            return list(self._subscriptions.keys())

    def shutdown(self, wait: bool = True) -> None:
        """Shutdown the event bus.

        Args:
            wait: If True, wait for pending async handlers to complete.
        """
        self._shutdown = True
        self._executor.shutdown(wait=wait)

    def reset(self) -> None:
        """Reset statistics and clear subscriptions (for testing)."""
        with self._lock:
            self._subscriptions.clear()
            self._stats = EventBusStats()
            self._shutdown = False


# Global event bus instance
_event_bus: EventBus | None = None
_bus_lock = threading.Lock()


def get_event_bus() -> EventBus:
    """Get the global event bus instance."""
    global _event_bus
    if _event_bus is None:
        with _bus_lock:
            if _event_bus is None:
                _event_bus = EventBus()
    return _event_bus


def reset_event_bus() -> None:
    """Reset the global event bus (for testing)."""
    global _event_bus
    with _bus_lock:
        if _event_bus is not None:
            _event_bus.shutdown(wait=False)
        _event_bus = None


def configure_event_bus(
    max_workers: int = 4,
    error_handler: Callable[[str, Event, Exception], None] | None = None,
) -> EventBus:
    """Configure the global event bus.

    Must be called before first use of get_event_bus().

    Args:
        max_workers: Maximum worker threads for async handlers.
        error_handler: Optional global error handler.

    Returns:
        The configured event bus.
    """
    global _event_bus
    with _bus_lock:
        if _event_bus is not None:
            _event_bus.shutdown(wait=False)
        _event_bus = EventBus(max_workers=max_workers, error_handler=error_handler)
    return _event_bus
