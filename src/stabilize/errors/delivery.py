"""Errors of the message-delivery contract: one marking transaction per delivery, pushes beside it."""

from __future__ import annotations

from typing import TYPE_CHECKING

from stabilize.errors.base import StabilizeError

if TYPE_CHECKING:
    from datetime import timedelta


class DuplicateDeliveryError(StabilizeError):
    """The delivered message was already marked processed, so this delivery's transaction rolled back."""

    code: int = 340

    def __init__(self, message_id: str, *, cause: Exception | None = None) -> None:
        super().__init__(f"message {message_id} was already processed by another delivery", cause=cause)
        self.message_id = message_id


class DeliveryContractError(StabilizeError):
    """A delivery committed a push outside the transaction that marked its message."""

    code: int = 341


class DeliveryPostponedError(StabilizeError):
    """The delivery did nothing and is wanted again after *delay*; its message returns to the queue unspent."""

    code: int = 342

    def __init__(self, reason: str, delay: timedelta) -> None:
        super().__init__(reason)
        self.delay = delay
