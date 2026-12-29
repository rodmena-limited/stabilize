"""When the message that recovery is about to re-issue was moved to the dead-letter queue."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("stabilize.recovery")

_CARRIED_OUT_BY = {"CancelWorkflow": ("CancelWorkflow", "CancelStage", "CompleteWorkflow")}


def dead_letter_moved_at(queue: Any, message: Any, execution_id: str) -> int | None:
    """The epoch millisecond at which *message* last became a dead letter, or None when it is none.

    A CancelWorkflow counts as one when a message that carries the cancel out is a dead letter.
    """
    lookup = getattr(queue, "dead_letter_moved_at_ms", None)
    if not callable(lookup):
        return None
    from stabilize.queue.messages import get_message_type_name

    target = getattr(message, "task_id", None) or getattr(message, "stage_id", None)
    name = get_message_type_name(message)
    try:
        moved = [lookup(kind, execution_id, target) for kind in _CARRIED_OUT_BY.get(name, (name,))]
        return max((int(at) for at in moved if at is not None), default=None)
    except Exception as e:
        logger.warning("Dead-letter lookup failed for workflow %s: %s", execution_id, e)
        return None
