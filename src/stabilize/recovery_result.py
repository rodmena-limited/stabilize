"""What a recovery sweep did, for one workflow and as a whole."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class RecoveryResult:
    """What a sweep did for one workflow.

    ``status`` is ``recovered``, ``partial``, ``skipped``, ``stale``, ``failed``,
    ``locked``, ``dead_lettered`` or ``dead_letter_stale``.
    """

    workflow_id: str
    status: str
    message: str
    stages_requeued: int = 0
    failed_pushes: int = 0


_COUNTED_OUTCOMES = frozenset(
    {"recovered", "partial", "skipped", "stale", "failed", "locked", "dead_lettered", "dead_letter_stale"}
)


@dataclass
class RecoverySummary:
    """What the last recovery sweep did, by outcome."""

    results: list[RecoveryResult] = field(default_factory=list)
    recovered: int = 0
    partial: int = 0
    skipped: int = 0
    stale: int = 0
    failed: int = 0
    locked: int = 0
    dead_lettered: int = 0
    dead_letter_stale: int = 0
    error: str | None = None

    @classmethod
    def of(cls, results: list[RecoveryResult]) -> RecoverySummary:
        summary = cls(results=list(results))
        for result in results:
            if result.status in _COUNTED_OUTCOMES:
                setattr(summary, result.status, getattr(summary, result.status) + 1)
        return summary
