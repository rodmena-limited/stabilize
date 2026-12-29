"""Handing a polled message to the worker pool: lease heartbeat, acknowledgement, reschedule, latch."""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from stabilize.errors.delivery import DeliveryPostponedError, DuplicateDeliveryError
from stabilize.errors.store_errors import is_store_unavailable
from stabilize.persistence.save_window import SaveWindow, save_window
from stabilize.persistence.stop_signal import bound_to
from stabilize.persistence.tenancy import TenancyModeChanged
from stabilize.queue.messages import Message, get_message_type_name
from stabilize.queue.processor.continuation import run_chain
from stabilize.queue.processor.lease_guard import lock_seconds, start_lock_heartbeat
from stabilize.queue.processor.poll_loop import postpone
from stabilize.queue.processor.redelivery import redelivery_delay
from stabilize.threads import in_context

if TYPE_CHECKING:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from stabilize.queue import Queue

logger = logging.getLogger(__name__)


class MessageSubmissionMixin:
    queue: Queue
    config: Any
    _lock: threading.Lock
    _active_count: int
    _executor: ThreadPoolExecutor | None
    _stopping: bool
    _fault: BaseException | None
    _stop_event: threading.Event

    if TYPE_CHECKING:

        def _handle_message(self, message: Message) -> None: ...

        def _latch(self, exc: BaseException) -> None: ...

        def _worker_finished(self) -> None: ...

        def _settle_or_ack(self, message: Message) -> None: ...

    def _submit_message(self, message: Message) -> None:
        """Submit a message to the thread pool for processing.

        Increments active_count before submitting. Used for external callers.
        """
        with self._lock:
            self._active_count += 1
        self._submit_message_internal(message)

    def _submit_message_internal(self, message: Message) -> None:
        """Submit a message without incrementing active_count.

        Used by _poll_loop which already incremented the count under lock.
        """

        def process_and_ack() -> None:
            try:
                bound_to(self._stop_event, run_chain)(self, message)
            finally:
                self._worker_finished()

        try:
            if self._executor is None:
                raise RuntimeError("processor is not running")
            self._executor.submit(in_context(process_and_ack))
        except RuntimeError:
            with self._lock:
                self._active_count -= 1
            self.queue.reschedule(message, timedelta(0))
            raise

    def _deliver(self, message: Message) -> bool:
        """Handle one message, then acknowledge, reschedule, postpone or latch; True when it ended cleanly."""
        window = SaveWindow(lock_seconds(self.queue))
        heartbeat_stop = start_lock_heartbeat(self.queue, self.config, message, window)
        try:
            with save_window(window):
                self._handle_message(message)
            self._settle_or_ack(message)
        except DeliveryPostponedError as e:
            logger.info("%s; the message returns in %.2f s", e, e.delay.total_seconds())
            postpone(self.queue, message, e.delay)
        except DuplicateDeliveryError as e:
            logger.info("%s; acknowledged without a second push", e)
            self.queue.ack(message)
        except TenancyModeChanged as e:
            self._latch(e)
        except Exception as e:
            logger.exception("Error handling %s", get_message_type_name(message))
            message.set_error_context(e)
            unavailable = is_store_unavailable(e)
            self.queue.reschedule(
                message,
                redelivery_delay(self.config.retry_delay, message, unavailable),
                store_unavailable=unavailable,
            )
        else:
            return True
        finally:
            if heartbeat_stop is not None:
                heartbeat_stop.set()
        return False
