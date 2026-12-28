"""What the poll loop does while its polls fail: longer waits, and one traceback for each reason."""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

LONGEST_WAIT_SECONDS = 5.0


class PollFailures:
    """Counts failed polls in a row. The wait doubles from *first_wait* up to ``LONGEST_WAIT_SECONDS``."""

    def __init__(self, first_wait: float) -> None:
        self._first_wait = first_wait
        self._count = 0
        self._reason: tuple[str, object] | None = None

    def failed(self, error: Exception) -> float:
        """Log *error* and return the seconds to wait before the next poll."""
        wait = max(self._first_wait, min(self._first_wait * 2.0 ** min(self._count, 30), LONGEST_WAIT_SECONDS))
        self._count += 1
        reason = (type(error).__name__, getattr(error, "sqlstate", None))
        if reason != self._reason:
            self._reason = reason
            logger.error("Error in poll loop, next poll in %.2f s", wait, exc_info=error)
        else:
            logger.warning("Poll %d in a row failed (%s: %s), next poll in %.2f s", self._count, reason[0], error, wait)
        return wait

    def succeeded(self) -> None:
        if self._count:
            logger.info("Polling works again after %d failed poll(s)", self._count)
        self._count = 0
        self._reason = None
