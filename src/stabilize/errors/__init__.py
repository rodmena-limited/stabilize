"""Stabilize error hierarchy.

All error classes are re-exported here for backward compatibility.
Import from ``stabilize.errors`` as before.
"""

from __future__ import annotations

from stabilize.errors.base import StabilizeBaseException, StabilizeError
from stabilize.errors.delivery import DeliveryContractError, DeliveryPostponedError, DuplicateDeliveryError
from stabilize.errors.permanent import ConfigurationError, PermanentError, RecoveryError
from stabilize.errors.store_errors import is_store_unavailable
from stabilize.errors.task import TaskError, TaskNotFoundError, TaskTimeoutError
from stabilize.errors.transient import BulkheadCapacityError, ConcurrencyError, TransientError
from stabilize.errors.utils import error_text, is_permanent, is_transient, truncate_error
from stabilize.errors.verification import TransientVerificationError, VerificationError
from stabilize.errors.workflow import (
    DeadLetterError,
    MultiInstanceRefusedError,
    QueueError,
    StageError,
    WorkflowError,
    WorkflowNotFoundError,
)

__all__ = [
    "BulkheadCapacityError",
    "ConcurrencyError",
    "ConfigurationError",
    "DeadLetterError",
    "DeliveryContractError",
    "DeliveryPostponedError",
    "DuplicateDeliveryError",
    "MultiInstanceRefusedError",
    "PermanentError",
    "QueueError",
    "RecoveryError",
    "StabilizeBaseException",
    "StabilizeError",
    "StageError",
    "TaskError",
    "TaskNotFoundError",
    "TaskTimeoutError",
    "TransientError",
    "TransientVerificationError",
    "VerificationError",
    "WorkflowError",
    "WorkflowNotFoundError",
    "error_text",
    "is_permanent",
    "is_store_unavailable",
    "is_transient",
    "truncate_error",
]
