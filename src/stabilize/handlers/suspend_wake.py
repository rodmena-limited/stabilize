"""The wake a suspended stage asked for: armed with the SUSPENDED write, matched by token, re-issued when due."""

from __future__ import annotations

import time
import uuid
from typing import TYPE_CHECKING, Any

from stabilize.queue.messages import SignalStage

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution
    from stabilize.queue.messages import Message
    from stabilize.tasks.result import TaskResult

WAKE_AT = "_wake_at"
WAKE_SIGNAL = "_wake_signal"
WAKE_ID = "_wake_id"
WAKE_KEYS = (WAKE_AT, WAKE_SIGNAL, WAKE_ID)


def clear_wake(stage: StageExecution) -> None:
    for key in WAKE_KEYS:
        stage.context.pop(key, None)


def _wake(stage: StageExecution, execution_type: str, signal_name: str, token: str) -> SignalStage:
    return SignalStage(
        execution_type=execution_type,
        execution_id=stage.execution.id,
        stage_id=stage.id,
        signal_name=signal_name,
        signal_data={WAKE_ID: token},
        persistent=False,
    )


def arm_wake(stage: StageExecution, result: TaskResult, execution_type: str) -> list[tuple[Message, float | None]]:
    """Write the wake the result asks for into the stage context and return its delayed message; [] when none."""
    clear_wake(stage)
    if result.wake_after_ms is None:
        return []
    token = uuid.uuid4().hex
    stage.context[WAKE_AT] = int(time.time() * 1000) + result.wake_after_ms
    stage.context[WAKE_SIGNAL] = result.wake_signal
    stage.context[WAKE_ID] = token
    return [(_wake(stage, execution_type, result.wake_signal, token), result.wake_after_ms / 1000.0)]


def wake_token(message: Any) -> str | None:
    """The token a SignalStage carries when the engine queued it as a wake; None for any other signal."""
    data = getattr(message, "signal_data", None)
    token = data.get(WAKE_ID) if isinstance(data, dict) else None
    return token if isinstance(token, str) and token else None


def wake_is_current(stage: StageExecution, token: str) -> bool:
    return stage.context.get(WAKE_ID) == token


def due_wake(stage: StageExecution, execution_type: str, now_ms: int) -> SignalStage | None:
    """The wake of a suspended stage whose time has come, rebuilt from the stage context; None when not due."""
    due = stage.context.get(WAKE_AT)
    token = stage.context.get(WAKE_ID)
    name = stage.context.get(WAKE_SIGNAL)
    if not isinstance(due, int) or isinstance(due, bool) or not isinstance(token, str) or not isinstance(name, str):
        return None
    if due > now_ms:
        return None
    return _wake(stage, execution_type, name, token)
