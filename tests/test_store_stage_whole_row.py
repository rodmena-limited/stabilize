from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Workflow
from stabilize.errors import ConcurrencyError
from stabilize.models.multi_instance import MultiInstanceConfig
from stabilize.models.stage.enums import JoinType, SplitType, SyntheticStageOwner
from stabilize.persistence.store import WorkflowStore
from stabilize.queue import Queue

PARENT_OF_A = "<id of stage a>"

CHANGES: list[tuple[str, Any]] = [
    ("requisite_stage_ref_ids", {"a", "b"}),
    ("join_type", JoinType.N_OF_M),
    ("join_threshold", 1),
    ("split_type", SplitType.OR),
    ("split_conditions", {"x": "ready == true"}),
    ("mi_config", MultiInstanceConfig(count=3, allow_dynamic=True, instance_type="noop")),
    ("deferred_choice_group", "group-1"),
    ("milestone_ref_id", "a"),
    ("milestone_status", "SUCCEEDED"),
    ("mutex_key", "lock-1"),
    ("cancel_region", "region-1"),
    ("name", "renamed"),
    ("type", "wait"),
    ("start_time_expiry", 1893456000000),
    ("parent_stage_id", PARENT_OF_A),
    ("synthetic_stage_owner", SyntheticStageOwner.STAGE_BEFORE),
    ("ref_id", "c2"),
]


def _stored(repository: WorkflowStore) -> Workflow:
    wf = Workflow.create(
        application="test",
        name="row",
        stages=[
            StageExecution.create(type="noop", name="a", ref_id="a"),
            StageExecution.create(type="noop", name="b", ref_id="b"),
            StageExecution.create(type="noop", name="c", ref_id="c", requisite_stage_ref_ids={"a"}),
        ],
    )
    repository.store(wf)
    return wf


def _write(repository: WorkflowStore, queue: Queue, path: str, stage: StageExecution) -> None:
    if path == "store":
        repository.store_stage(stage)
        return
    with repository.transaction(queue) as txn:
        txn.store_stage(stage)


def _comparable(value: Any) -> Any:
    return value.to_dict() if isinstance(value, MultiInstanceConfig) else value


@pytest.mark.parametrize("path", ["store", "transaction"])
@pytest.mark.parametrize(("field", "value"), CHANGES, ids=[name for name, _ in CHANGES])
def test_store_stage_keeps_a_changed_field_of_a_stored_stage(
    repository: WorkflowStore, queue: Queue, path: str, field: str, value: Any
) -> None:
    wf = _stored(repository)
    by_ref = {s.ref_id: s for s in repository.retrieve(wf.id).stages}
    if value == PARENT_OF_A:
        value = by_ref["a"].id
    stage = repository.retrieve_stage(by_ref["c"].id)
    version_before = stage.version
    assert _comparable(getattr(stage, field)) != _comparable(value), "the test value equals the stored one"
    setattr(stage, field, value)
    stage.context["note"] = "written with the change"
    _write(repository, queue, path, stage)
    whole = next(s for s in repository.retrieve(wf.id).stages if s.id == stage.id)
    single = repository.retrieve_stage(stage.id)
    assert _comparable(getattr(whole, field)) == _comparable(value), (
        f"store_stage reported success and {field} read back as {getattr(whole, field)!r}"
    )
    assert _comparable(getattr(single, field)) == _comparable(value)
    assert whole.context.get("note") == "written with the change"
    assert whole.version == version_before + 1


@pytest.mark.parametrize("path", ["store", "transaction"])
def test_changed_requisites_are_what_the_upstream_and_downstream_lookups_answer_from(
    repository: WorkflowStore, queue: Queue, path: str
) -> None:
    wf = _stored(repository)
    by_ref = {s.ref_id: s for s in repository.retrieve(wf.id).stages}
    stage = repository.retrieve_stage(by_ref["c"].id)
    assert {s.ref_id for s in repository.get_upstream_stages(wf.id, "c")} == {"a"}
    stage.requisite_stage_ref_ids = {"a", "b"}
    _write(repository, queue, path, stage)
    upstream = {s.ref_id for s in repository.get_upstream_stages(wf.id, "c")}
    assert upstream == {"a", "b"}, f"the upstream lookup answered from the old requisites: {sorted(upstream)}"
    assert "c" in {s.ref_id for s in repository.get_downstream_stages(wf.id, "b")}
    stage = repository.retrieve_stage(by_ref["c"].id)
    stage.requisite_stage_ref_ids = {"b"}
    _write(repository, queue, path, stage)
    assert {s.ref_id for s in repository.get_upstream_stages(wf.id, "c")} == {"b"}
    assert "c" not in {s.ref_id for s in repository.get_downstream_stages(wf.id, "a")}


@pytest.mark.parametrize("path", ["store", "transaction"])
def test_a_stale_copy_cannot_put_old_requisites_back(repository: WorkflowStore, queue: Queue, path: str) -> None:
    wf = _stored(repository)
    by_ref = {s.ref_id: s for s in repository.retrieve(wf.id).stages}
    stale = repository.retrieve_stage(by_ref["c"].id)
    fresh = repository.retrieve_stage(by_ref["c"].id)
    fresh.context["writer"] = "first"
    _write(repository, queue, path, fresh)
    stale.requisite_stage_ref_ids = {"b"}
    with pytest.raises(ConcurrencyError):
        _write(repository, queue, path, stale)
    stored = repository.retrieve_stage(by_ref["c"].id)
    assert stored.requisite_stage_ref_ids == {"a"}
    assert stored.context.get("writer") == "first"
