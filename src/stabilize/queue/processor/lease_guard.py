"""Detect a synchronous processor running on an unrenewed queue lease.

``process_one()`` runs its handler under the same lock heartbeat as the
asynchronous ``start()`` path. When the heartbeat is disabled, or the queue
cannot extend a lock, nothing renews the lease: a queue whose ``lock_duration``
is shorter than a handler makes the message visible again mid-flight, and a
later poll re-runs it -- silent double execution, with no error on either side.

``PostgresQueue(dsn)`` looks complete and is only safe if something is
renewing. This module makes that condition loud at the first synchronous poll
rather than at the first slow handler.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from stabilize.threads import in_context

if TYPE_CHECKING:
    from stabilize.persistence.save_window import SaveWindow
    from stabilize.queue.interface import Queue
    from stabilize.queue.messages import Message

logger = logging.getLogger(__name__)

DEFAULT_MIN_SYNC_LEASE = timedelta(minutes=5)


def lease_duration(queue: Queue | Any) -> timedelta | None:
    """The queue's message lease, when it exposes one."""
    duration = getattr(queue, "lock_duration", None)
    return duration if isinstance(duration, timedelta) else None


def lock_seconds(queue: Queue | Any) -> float | None:
    duration = lease_duration(queue)
    return None if duration is None else duration.total_seconds()


def check_sync_lease(
    queue: Queue | Any,
    minimum: timedelta = DEFAULT_MIN_SYNC_LEASE,
) -> str | None:
    """Return a warning when a synchronous drain has no lease renewal.

    Returns None when the queue exposes no lease, or the lease is at least
    *minimum*. The caller is responsible for warning only once.
    """
    duration = lease_duration(queue)
    if duration is None or duration >= minimum:
        return None
    return (
        f"{type(queue).__name__} has lock_duration={duration.total_seconds():.0f}s and this "
        "is the SYNCHRONOUS path (process_all/process_one) with the lock heartbeat off "
        "(enable_lock_heartbeat=False, or the queue cannot extend a lock), so nothing renews "
        "the lease. A handler running longer than the lease makes its message visible "
        "to another consumer while it is still running, and a later poll can execute it "
        "AGAIN with no error on either side. Size lock_duration above your worst-case "
        f"single message (e.g. {type(queue).__name__}(dsn, lock_duration=timedelta(minutes=30))), "
        "or leave enable_lock_heartbeat on so the heartbeat renews it."
    )


def start_lock_heartbeat(
    queue: Queue | Any,
    config: Any,
    message: Message,
    window: SaveWindow | None = None,
) -> threading.Event | None:
    """Start a heartbeat renewing *message*'s queue lock while it is handled.

    Without renewal, a handler outliving the queue's lock_duration lets the
    message become visible again and a second worker re-executes
    still-running, side-effecting work. Returns the stop event, or None when
    heartbeating is disabled or the queue cannot extend a lock.

    A renewal that finds the message leased to another delivery is tried again:
    that delivery hands the message back when it finds the task busy. Each
    renewal that reaches the queue moves *window* on.
    """
    from stabilize.queue.messages import get_message_type_name

    if not getattr(config, "enable_lock_heartbeat", False):
        return None
    if getattr(message, "message_id", None) is None:
        return None
    extend = getattr(queue, "extend_lock", None)
    if extend is None or not callable(extend):
        return None

    interval = config.lock_heartbeat_interval_seconds
    if interval is None:
        duration = lease_duration(queue)
        interval = duration.total_seconds() / 3.0 if duration is not None else 20.0
    interval = max(0.05, float(interval))

    stop = threading.Event()

    retry = min(interval, 1.0)

    def beat() -> None:
        wait = interval
        while not stop.wait(wait):
            asked_at = time.monotonic()
            try:
                if extend(message) and window is not None:
                    window.renewed(asked_at)
            except ValueError as exc:
                logger.error("Lock heartbeat for %s stopped: %s", get_message_type_name(message), exc)
                return
            except Exception as exc:
                logger.warning(
                    "Lock heartbeat failed for %s, retrying in %.2fs: %s",
                    get_message_type_name(message),
                    retry,
                    exc,
                )
                wait = retry
                continue
            wait = interval

    threading.Thread(target=in_context(beat), daemon=True, name="stabilize-lock-heartbeat").start()
    return stop
