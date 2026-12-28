"""Which stages give a reducer their values: for each branch into a join, the nearest stages that have the key."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from stabilize.dag.edges import is_dead_edge
from stabilize.dag.merge import LAST_OUTPUTS, merged_ancestors, read_by
from stabilize.models.status import RUN_COMPLETE_STATUSES, WorkflowStatus

if TYPE_CHECKING:
    from collections.abc import Iterable
    from collections.abc import Set as AbstractSet

    from stabilize.models.stage import StageExecution

_PASSED = RUN_COMPLETE_STATUSES | {WorkflowStatus.SKIPPED}


class Branches:
    """The ancestors of one stage, as its reducers and its merge read them."""

    def __init__(self, stage: StageExecution, stages: Iterable[StageExecution]) -> None:
        self._stage = stage
        found = {one.ref_id: one for one in stages}
        self._before: dict[str, StageExecution] = {}
        waiting = sorted(stage.requisite_stage_ref_ids)
        while waiting:
            ref = waiting.pop()
            if ref in found and ref not in self._before:
                self._before[ref] = found[ref]
                waiting.extend(found[ref].requisite_stage_ref_ids)
        lineage = {stage.ref_id, *self._before}
        self._outputs = {
            ref: one.outputs if one.status in RUN_COMPLETE_STATUSES else read_by(lineage, one.outputs, one.context)
            for ref, one in self._before.items()
        }

    def merged(self, without: AbstractSet[str]) -> dict[str, Any]:
        """The merged outputs of the ancestors, leaving out the keys in *without*."""
        return merged_ancestors(
            self._stage.ref_id,
            {ref: set(one.requisite_stage_ref_ids) for ref, one in self._before.items()},
            {
                ref: {key: value for key, value in held.items() if key not in without}
                for ref, held in self._outputs.items()
            },
            {},
        )

    def values(self, key: str) -> list[dict[str, Any]]:
        """The outputs that have *key*, one for each stage that gives its value, in the order of the branches.

        A direct upstream gives its own value. One that ended without the key gives the values of the nearest
        stages before it, except those that lie before a stage which gives a value itself.
        """
        given: dict[str, None] = {}
        nearest: set[str] = set()
        for upstream in self._upstreams(self._stage):
            if key in self._outputs[upstream.ref_id]:
                given[upstream.ref_id] = None
                nearest.discard(upstream.ref_id)
                continue
            for ref in self._nearest(key, upstream):
                if ref not in given:
                    given[ref] = None
                    nearest.add(ref)
        superseded = nearest & self._all_before(given)
        return [self._outputs[ref] for ref in given if ref not in superseded]

    def _upstreams(self, stage: StageExecution) -> list[StageExecution]:
        known = [self._before[ref] for ref in stage.requisite_stage_ref_ids if ref in self._before]
        return sorted(known, key=lambda one: one.id)

    def _nearest(self, key: str, upstream: StageExecution) -> list[str]:
        if is_dead_edge(self._stage, upstream):
            return []
        found: list[str] = []
        seen = {upstream.ref_id}
        level = [upstream]
        while level:
            further: list[StageExecution] = []
            for one in level:
                if one.status not in _PASSED and not one.context.get(LAST_OUTPUTS):
                    continue
                for before in self._upstreams(one):
                    if before.ref_id in seen or is_dead_edge(one, before):
                        continue
                    seen.add(before.ref_id)
                    if key in self._outputs[before.ref_id]:
                        found.append(before.ref_id)
                    else:
                        further.append(before)
            level = further
        return found

    def _all_before(self, refs: Iterable[str]) -> set[str]:
        reached: set[str] = set()
        waiting = [before for ref in refs for before in self._before[ref].requisite_stage_ref_ids]
        while waiting:
            ref = waiting.pop()
            if ref in self._before and ref not in reached:
                reached.add(ref)
                waiting.extend(self._before[ref].requisite_stage_ref_ids)
        return reached
