"""The stored events of one workflow, read again and again while the workflow runs."""

from __future__ import annotations

import logging
import time
from collections import deque
from typing import TYPE_CHECKING

from stabilize.errors.store_errors import is_store_unavailable

if TYPE_CHECKING:
    from collections.abc import Iterator

    from stabilize.events.base import Event
    from stabilize.events.store.interface import EventStore

logger = logging.getLogger(__name__)

LATE_COMMIT_SECONDS = 30.0
UNCOMMITTED_SEQUENCES = 1000
LONGEST_SECONDS_UNREAD = 0.8


class CatchUp:
    """Yields each event of a workflow once.

    PostgreSQL assigns a sequence when an event is inserted, so an event can be committed after one with a
    higher sequence. Each read therefore starts at the highest sequence that was known LATE_COMMIT_SECONDS ago.
    """

    def __init__(self, store: EventStore, workflow_id: str) -> None:
        self._store = store
        self._workflow_id = workflow_id
        self._known: set[str] = set()
        self._from = 0
        self._highest = 0
        self._marks: deque[tuple[float, int]] = deque()
        self._read_at = 0.0
        self._skip = False
        self._unavailable = False

    def history(self) -> Iterator[Event]:
        """The events stored so far."""
        yield from self._read()

    def skip_history(self) -> None:
        """Take the events stored so far as known, or those of the first read that succeeds."""
        self._skip = True
        for _ in self.new_events(None):
            pass

    def new_events(self, told: Event | None) -> Iterator[Event]:
        """The events stored since the last read, then *told* from the bus unless it was one of them.

        An event that is on the bus only does not cause a read of its own.
        """
        if told is None or told.sequence or time.monotonic() - self._read_at >= LONGEST_SECONDS_UNREAD:
            try:
                yield from self._read()
            except Exception as error:
                if not is_store_unavailable(error):
                    raise
                if not self._unavailable:
                    logger.warning(
                        "The event store is unavailable; the stream of workflow %s goes on with the events of "
                        "this process: %s",
                        self._workflow_id,
                        error,
                    )
                self._unavailable = True
            else:
                self._unavailable = False
        if told is not None and told.event_id not in self._known:
            self._known.add(told.event_id)
            yield told

    def _read(self) -> Iterator[Event]:
        asked_at = self._read_at = time.monotonic()
        while self._marks and self._marks[0][0] <= asked_at - LATE_COMMIT_SECONDS:
            self._from = max(self._from, self._marks.popleft()[1])
        skip = self._skip
        if skip:
            self._from = max(0, self._store.get_current_sequence() - UNCOMMITTED_SEQUENCES)
        for event in self._store.get_events_for_workflow(self._workflow_id, self._from):
            self._highest = max(self._highest, event.sequence)
            if event.event_id not in self._known:
                self._known.add(event.event_id)
                if not skip:
                    yield event
        self._skip = False
        if not self._marks or self._marks[-1][1] < self._highest:
            self._marks.append((asked_at, self._highest))
