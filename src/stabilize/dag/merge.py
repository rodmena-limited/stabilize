"""Deterministic merge of ancestor outputs.

Both persistence backends previously carried this algorithm verbatim, seeding a
topological sort from a ``set``. Python randomises string hashing per process, so
sibling order — and therefore which ancestor won a last-write-wins key collision
— varied by process. Two workers could hand the same stage different inputs for
the same stored state.

Ordering is now stable. Stability is not the same as correctness: when two
ancestors that are not ordered relative to each other write the same key with
different values, no tie-break is more right than another, so the collision is
reported rather than silently resolved.
"""

from __future__ import annotations

import logging
import os
from collections import deque
from typing import TYPE_CHECKING, Any

from stabilize.models.stage.engine_keys import LOOP_KEYS
from stabilize.models.status import RUN_COMPLETE_STATUSES

if TYPE_CHECKING:
    from collections.abc import Mapping
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution

logger = logging.getLogger(__name__)

STRICT_ENV = "STABILIZE_MERGE_STRICT"
LOOP_ITERATIONS = "_loop_iterations"
LAST_OUTPUTS = "_last_complete_run"


class AmbiguousOutputMergeError(Exception):
    """Two unordered ancestors disagree on the value of the same output key."""


def _strict() -> bool:
    return os.environ.get(STRICT_ENV, "").strip().lower() in {"1", "true", "yes", "on"}


def topological_order(
    ancestors: set[str],
    requisites_of: dict[str, set[str]],
) -> list[str]:
    """Kahn's algorithm over the ancestor subgraph, in a stable order.

    Ties are broken by ref_id so the result does not depend on set iteration
    order, which varies with the process hash seed.
    """
    in_degree = dict.fromkeys(ancestors, 0)
    graph: dict[str, list[str]] = {aid: [] for aid in ancestors}

    for aid in sorted(ancestors):
        for req in sorted(requisites_of.get(aid, set())):
            if req in ancestors:
                graph[req].append(aid)
                in_degree[aid] += 1

    queue = deque(sorted(aid for aid in ancestors if in_degree[aid] == 0))
    ordered: list[str] = []
    while queue:
        current = queue.popleft()
        ordered.append(current)
        ready = []
        for successor in graph[current]:
            in_degree[successor] -= 1
            if in_degree[successor] == 0:
                ready.append(successor)
        for successor in sorted(ready):
            queue.append(successor)

    return ordered


def _reaches(graph: dict[str, list[str]], position: dict[str, int], source: str, target: str) -> bool:
    """Whether target is downstream of source within the ancestor subgraph.

    A path runs along the topological order, so a stage that comes after the target is not on it.
    """
    limit = position[target]
    seen = {source}
    queue = deque([source])
    while queue:
        current = queue.popleft()
        for successor in graph.get(current, ()):
            if successor == target:
                return True
            if position[successor] > limit:
                continue
            if successor not in seen:
                seen.add(successor)
                queue.append(successor)
    return False


def _comparable(value: Any) -> Any:
    """A hashable value that equals another one when the originals are equal.

    Raises:
        TypeError: for a value that has none
    """
    if isinstance(value, dict):
        return (dict, frozenset((key, _comparable(item)) for key, item in value.items()))
    if isinstance(value, list):
        return (list, tuple(map(_comparable, value)))
    hash(value)
    return value


class _JoinedList:
    """A list that takes up the items of further lists which it does not hold yet."""

    def __init__(self, items: list[Any]) -> None:
        self.items = items
        self._held: set[Any] | None = None

    def join(self, more: list[Any]) -> None:
        try:
            held = self._held if self._held is not None else set(map(_comparable, self.items))
            candidates = [(item, _comparable(item)) for item in more]
        except TypeError:
            self._held = None
            self.items.extend(item for item in more if item not in self.items)
            return
        for item, known_as in candidates:
            if known_as not in held:
                held.add(known_as)
                self.items.append(item)
        self._held = held


def merge_ancestor_outputs(
    ordered_ancestors: list[str],
    outputs_of: dict[str, dict[str, Any]],
    requisites_of: dict[str, set[str]],
    *,
    stage_ref_id: str = "",
) -> dict[str, Any]:
    """Merge ancestor outputs in a stable order, reporting real ambiguity.

    Lists concatenate and the per-loop counters join; everything else is
    last-write-wins along the topological order. A collision between two ancestors with no path between them is
    ambiguous by construction: reported at WARNING, or raised when
    ``STABILIZE_MERGE_STRICT`` is set.
    """
    in_scope = set(ordered_ancestors)
    graph: dict[str, list[str]] = {aid: [] for aid in in_scope}
    for aid in in_scope:
        for req in requisites_of.get(aid, set()):
            if req in in_scope:
                graph[req].append(aid)

    position = {aid: index for index, aid in enumerate(ordered_ancestors)}
    merged: dict[str, Any] = {}
    joined: dict[str, _JoinedList] = {}
    written_by: dict[str, str] = {}

    for aid in ordered_ancestors:
        for key, value in outputs_of.get(aid, {}).items():
            previous_writer = written_by.get(key)

            if key in merged and isinstance(merged[key], list) and isinstance(value, list):
                if key not in joined or joined[key].items is not merged[key]:
                    joined[key] = _JoinedList(merged[key])
                joined[key].join(value)
                written_by[key] = aid
                continue

            if key == LOOP_ITERATIONS and isinstance(merged.get(key), dict) and isinstance(value, dict):
                merged[key] = {**merged[key], **value}
                written_by[key] = aid
                continue

            if (
                previous_writer is not None
                and key not in LOOP_KEYS
                and merged.get(key) != value
                and not _reaches(graph, position, previous_writer, aid)
                and not _reaches(graph, position, aid, previous_writer)
            ):
                message = (
                    f"Ambiguous output merge for stage {stage_ref_id!r}: "
                    f"ancestors {previous_writer!r} and {aid!r} are unordered "
                    f"relative to each other and both set {key!r} "
                    f"({merged.get(key)!r} vs {value!r}). "
                    f"{aid!r} wins by ref_id ordering, which is a tie-break "
                    f"convention and not a semantic."
                )
                if _strict():
                    raise AmbiguousOutputMergeError(message)
                logger.warning("%s", message)

            merged[key] = list(value) if isinstance(value, list) else value
            written_by[key] = aid

    return merged


def read_by(lineage: AbstractSet[str], outputs: dict[str, Any], context: Mapping[str, Any]) -> dict[str, Any]:
    """What a stage reads of an ancestor whose latest run has not come to its own end.

    It is the last complete run, or else the outputs. *lineage* is the stage and its ancestors. The last run
    counts when it names one of them as a reader, or when it names no reader.
    """
    last = context.get(LAST_OUTPUTS)
    if not last:
        return outputs
    readers = last["readers"]
    return dict(last["outputs"]) if readers is None or not lineage.isdisjoint(readers) else outputs


def outputs_read(stage: StageExecution, reader: StageExecution) -> dict[str, Any]:
    """The outputs that *reader* gets of *stage*, which it requires."""
    if stage.status in RUN_COMPLETE_STATUSES:
        return stage.outputs
    return read_by({reader.ref_id, *reader.requisite_stage_ref_ids}, stage.outputs, stage.context)


def merged_ancestors(
    stage_ref_id: str,
    requisites_of: dict[str, set[str]],
    outputs_of: dict[str, dict[str, Any]],
    unfinished: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """The merged outputs of the stages given, which are a stage's ancestors; the stage itself is left out.

    *unfinished* holds the context of each ancestor whose latest run has not come to its own end.
    """
    lineage = {stage_ref_id, *requisites_of}
    ancestors = lineage - {stage_ref_id}
    ordered = topological_order(ancestors, requisites_of)
    read = {ref: read_by(lineage, outputs, unfinished.get(ref, {})) for ref, outputs in outputs_of.items()}
    return merge_ancestor_outputs(ordered, read, requisites_of, stage_ref_id=stage_ref_id)
