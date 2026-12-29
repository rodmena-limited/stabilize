"""Mixin classes for QueueProcessor.

Provides handler registration, message deduplication, and DLQ management logic.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, cast

from stabilize import metrics
from stabilize.events.recorder.context import event_context
from stabilize.events.txn_scope import discard_held
from stabilize.persistence.committed_marks import (
    DEFECT_LIMIT,
    DeliveryDefect,
    begin_delivery,
    consume_acked,
    consume_committed,
    delivery_defects,
    end_delivery,
    log_defect,
    record_dropped_events,
)
from stabilize.persistence.tenancy import TenancyModeChanged, bind_tenant
from stabilize.queue.messages import Message, get_message_type_name
from stabilize.queue.processor.handler_base import MessageHandler

if TYPE_CHECKING:
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.queue.dedup import BloomDeduplicator
    from stabilize.resilience.bulkheads import TaskBulkheadManager
    from stabilize.resilience.circuits import WorkflowCircuitFactory
    from stabilize.resilience.config import HandlerConfig
    from stabilize.tasks.registry import TaskRegistry

logger = logging.getLogger(__name__)


class _DiagnosticMarkerHandler(MessageHandler[Any]):
    """Consumes Invalid* diagnostic marker messages after logging them.

    These markers are pushed by handlers when a referenced entity is
    missing; their lifecycle ends here. Without a registered handler
    they would trip the unregistered-type hard error and cycle through
    retries into the DLQ.
    """

    def __init__(self, message_type: type[Message]) -> None:
        self._message_type = message_type

    @property
    def message_type(self) -> type[Message]:
        return self._message_type

    def handle(self, message: Message) -> None:
        logger.error(
            "Diagnostic marker: %s (execution=%s)",
            get_message_type_name(message),
            getattr(message, "execution_id", "?"),
        )


class QueueProcessorMixin:
    """Mixin providing handler registration, message handling, and DLQ management."""

    delivery_defects: list[DeliveryDefect]
    if TYPE_CHECKING:

        def _latch(self, exc: BaseException) -> None: ...

    _dedup: BloomDeduplicator

    # These attributes are expected to be defined in the class using this mixin
    _handlers: dict[type[Message], MessageHandler[Any]]
    _store: WorkflowStore | None
    queue: Queue
    config: Any  # QueueProcessorConfig

    def _register_default_handlers(
        self,
        queue: Queue,
        store: WorkflowStore,
        task_registry: TaskRegistry,
        bulkhead_manager: TaskBulkheadManager | None = None,
        circuit_factory: WorkflowCircuitFactory | None = None,
        handler_config: HandlerConfig | None = None,
    ) -> None:
        """Register all default message handlers.

        Args:
            queue: The message queue
            store: The workflow store
            task_registry: The task registry
            bulkhead_manager: Optional bulkhead manager for RunTaskHandler
            circuit_factory: Optional circuit breaker factory
            handler_config: Optional handler configuration
        """
        from stabilize.handlers.defaults import default_handlers

        if handler_config is not None:
            from stabilize.resilience.config import env_settings_overridden

            overridden = env_settings_overridden(handler_config)
            if overridden:
                logger.warning(
                    "QueueProcessor(handler_config=...) overrides environment settings for: %s",
                    ", ".join(overridden),
                )

        all_handlers = default_handlers(
            queue,
            store,
            task_registry,
            bulkhead_manager=bulkhead_manager,
            circuit_factory=circuit_factory,
            handler_config=handler_config,
        )

        from stabilize.queue.messages import (
            InvalidStageId,
            InvalidTaskId,
            InvalidTaskType,
            InvalidWorkflowId,
        )

        for marker_type in (InvalidWorkflowId, InvalidStageId, InvalidTaskId, InvalidTaskType):
            all_handlers.append(_DiagnosticMarkerHandler(marker_type))

        for h in all_handlers:
            handler = cast("MessageHandler[Any]", h)
            self._handlers[handler.message_type] = handler
            logger.debug("Registered handler for %s", handler.message_type.__name__)

    def _handle_message(self, message: Message) -> None:
        """Handle a message with the appropriate handler.

        If deduplication is enabled, uses a two-tier approach:
        1. Bloom filter for fast probabilistic check (no DB query)
        2. Database check for bloom filter positives (to confirm)

        This provides O(1) fast-path for new messages while still
        guaranteeing no duplicate processing.
        """
        message_type = type(message)
        handler = self._handlers.get(message_type)

        if handler is None:
            # A silently-acked unhandled message is a lost instruction
            # (e.g. a cancel that never cancels). Raise so the processor's
            # error path retries it and escalates to the DLQ, where it is
            # visible, instead of consuming and discarding it.
            raise RuntimeError(f"No handler registered for {get_message_type_name(message)}")

        # Check for duplicate message (idempotency)
        message_id = getattr(message, "message_id", None)
        execution_id = getattr(message, "execution_id", None)

        if self.config.enable_deduplication and message_id is not None:
            dedup = self._dedup

            # A bloom negative only proves "definitely new" while the filter
            # is authoritative (hydrated from the store, not reset since) AND
            # this process is the store's only writer — an empty bloom after a
            # restart/rotation, or a peer worker marking messages processed,
            # must not skip the durable check, or already-processed messages
            # re-execute on redelivery. The negative-cache fast path is
            # therefore opt-in via dedup_trust_negative_cache.
            trust_negative = getattr(self.config, "dedup_trust_negative_cache", False)
            counted = getattr(type(self.queue), "counts_deliveries", False) is True
            first_delivery = counted and getattr(message, "attempts", None) == 1
            durable_check = not first_delivery and (
                dedup.maybe_seen(message_id) or not (trust_negative and dedup.authoritative)
            )
            if durable_check and self._store is not None and self._store.is_message_processed(message_id):
                logger.info(
                    "Skipping duplicate message %s (%s)",
                    message_id,
                    get_message_type_name(message),
                )
                return

            # Check if bloom filter needs rotation
            if dedup.should_reset(threshold=0.7):
                logger.info(
                    "Bloom filter fill ratio %.2f exceeds threshold, resetting",
                    dedup.fill_ratio,
                )
                dedup.reset()
                # Restore the fast path if the store can enumerate processed IDs
                self._hydrate_deduplicator()

        logger.debug("Handling %s (execution=%s)", get_message_type_name(message), execution_id or "N/A")

        begin_delivery(message)
        try:
            with bind_tenant(getattr(self._store, "tenant", "") or ""), event_context(execution_id or ""):
                handler.handle(message)
        finally:
            leftover = discard_held()
            if leftover:
                record_dropped_events(leftover)
                logger.warning(
                    "%d event(s) held by %s never reached a store transaction and were dropped",
                    leftover,
                    get_message_type_name(message),
                )
            end_delivery()
        self._check_delivery(message, message_id)

        # Mark message as processed for deduplication
        if self.config.enable_deduplication and message_id is not None:
            # Mark in bloom filter (fast, in-memory)
            dedup = self._dedup
            dedup.mark_seen(message_id)

            if self._store is not None and not consume_committed(message_id):
                self._store.claim_message(
                    message_id=message_id,
                    handler_type=get_message_type_name(message),
                    execution_id=execution_id,
                )

    def _settle_or_ack(self, message: Message) -> None:
        message_id = getattr(message, "message_id", None)
        if message_id and consume_acked(message_id):
            if callable(getattr(type(self.queue), "settle", None)):
                self.queue.settle(message)
            return
        self.queue.ack(message)

    def _check_delivery(self, message: Message, message_id: str | None) -> None:
        reasons = delivery_defects(message_id)
        if not reasons:
            return
        kind = get_message_type_name(message)
        defect = DeliveryDefect(message_type=kind, message_id=message_id, reasons=tuple(reasons))
        log_defect(defect)
        defects = self.delivery_defects
        if len(defects) < DEFECT_LIMIT:
            defects.append(defect)
        metrics.increment("stabilize.delivery.defects", message_type=kind)
        logger.error("Delivery contract broken for %s %s: %s", kind, message_id, "; ".join(reasons))

    def _hydrate_deduplicator(self) -> None:
        """Hydrate the bloom filter from the store's processed_messages.

        Grants the bloom authority (negatives skip the DB check) only when
        the store can enumerate ALL processed message IDs and they fit the
        filter's capacity. Otherwise the bloom stays advisory and every
        message is confirmed against the durable store — slower but safe.
        """
        if self._store is None:
            return
        dedup = self._dedup
        capacity = dedup.expected_items
        try:
            # Fetch one beyond capacity so truncation is detectable.
            ids = self._store.get_processed_message_ids(limit=capacity + 1)
        except TenancyModeChanged:
            raise
        except Exception as e:
            logger.warning("Dedup hydration failed; bloom stays advisory: %s", e)
            return
        if ids is None:
            return  # store cannot enumerate; bloom stays advisory
        if len(ids) > capacity:
            logger.warning(
                "processed_messages count exceeds bloom capacity (%d > %d); bloom stays advisory",
                len(ids),
                capacity,
            )
            return
        count = dedup.hydrate(ids)
        logger.debug("Hydrated dedup bloom filter with %d processed message IDs", count)

    def _drop_finished_results(self) -> None:
        if self._store is None:
            return
        from stabilize.handlers.run_task import held_results

        try:
            held_results.drop_finished(self._store)
        except TenancyModeChanged as e:
            self._latch(e)
            raise
        except Exception as e:
            logger.warning("Held results could not be checked against the store: %s", e)

    def _check_dlq(self) -> None:
        """Check for expired messages and move them to DLQ, and forget held results that no task waits for.

        Only works if the queue supports DLQ (has check_and_move_expired method).
        """
        self._drop_finished_results()
        if hasattr(self.queue, "check_and_move_expired"):
            try:
                moved = self.queue.check_and_move_expired()
                if moved > 0:
                    logger.info("Moved %d expired messages to DLQ", moved)
            except TenancyModeChanged as e:
                self._latch(e)
                raise
            except Exception as e:
                logger.warning("Error checking DLQ: %s", e)
