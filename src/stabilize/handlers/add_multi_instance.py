"""AddMultiInstanceHandler - adds a new instance to a running MI activity.

Implements WCP-15: Multiple Instances without a priori Run-Time Knowledge.
Dynamically creates new parallel instances during execution.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from stabilize.errors import MultiInstanceRefusedError
from stabilize.handlers.base import StabilizeHandler
from stabilize.queue.messages import AddMultiInstance
from stabilize.stages.dynamic_instance import INSTANCE_COUNT, REFUSED, add_instance_in, admit, refusal_record

if TYPE_CHECKING:
    from datetime import timedelta

    from stabilize.events.recorder import EventRecorder
    from stabilize.models.stage import StageExecution
    from stabilize.persistence.store import WorkflowStore
    from stabilize.queue import Queue
    from stabilize.resilience.config import HandlerConfig

logger = logging.getLogger(__name__)


class AddMultiInstanceHandler(StabilizeHandler[AddMultiInstance]):
    """Handler for AddMultiInstance messages.

    Execution flow:
    1. Load the parent MI stage
    2. Refuse when it cannot take an instance: record _mi_dynamic_refused on it and mark the message
    3. Store the new instance, add it to the requisites of the parent's join when there is one,
       push StartStage for it and mark the message, in one transaction
    """

    def __init__(
        self,
        queue: Queue,
        repository: WorkflowStore,
        retry_delay: timedelta | None = None,
        handler_config: HandlerConfig | None = None,
        event_recorder: EventRecorder | None = None,
    ) -> None:
        super().__init__(queue, repository, retry_delay, handler_config, event_recorder=event_recorder)

    @property
    def message_type(self) -> type[AddMultiInstance]:
        return AddMultiInstance

    def handle(self, message: AddMultiInstance) -> None:
        """Handle the AddMultiInstance message."""
        self.retry_on_concurrency_error(
            lambda: self._handle_with_retry(message),
            f"adding multi-instance to stage {message.stage_id}",
        )

    def _handle_with_retry(self, message: AddMultiInstance) -> None:
        """Inner handle logic to be retried."""

        def on_stage(stage: StageExecution) -> None:
            place = admit(self.repository, stage)
            if isinstance(place, MultiInstanceRefusedError):
                logger.error(
                    "AddMultiInstance for stage %s refused (%s): %s",
                    stage.name,
                    place.refusal,
                    place.reason,
                )
                stage.context[REFUSED] = refusal_record(place)
                with self.repository.transaction(self.queue) as txn:
                    txn.store_stage(stage)
                    self.mark_in(txn, message, "AddMultiInstance")
                return

            with self.repository.transaction(self.queue) as txn:
                instance = add_instance_in(txn, stage, place, message.instance_context)
                self.mark_in(txn, message, "AddMultiInstance")

            logger.info(
                "Added MI instance %s to stage %s (total: %d)",
                instance.ref_id,
                stage.name,
                stage.context.get(INSTANCE_COUNT, 0),
            )

        self.with_stage(message, on_stage)
