from __future__ import annotations

from typing import Any

import pytest

from stabilize import StageExecution, Task, TaskResult
from stabilize.models.status import WorkflowStatus as S
from stabilize.resilience.circuits import WorkflowCircuitFactory
from stabilize.resilience.config import ResilienceConfig
from tests.flow_engine import Engine, by_ref, show, stage


class Broken(Task):
    def execute(self, s: StageExecution) -> TaskResult:
        raise ValueError("broken input")


class Counted:
    def __init__(self) -> None:
        self.own = WorkflowCircuitFactory(ResilienceConfig(database_url=None))
        self.got: list[tuple[Any, ...]] = []
        self.cleared: list[tuple[Any, ...]] = []


class WithoutTenant(Counted):
    def get_circuit(self, workflow_execution_id: str, task_type: str) -> Any:
        self.got.append((workflow_execution_id, task_type))
        return self.own.get_circuit(workflow_execution_id, task_type)

    def clear_workflow_circuits(self, workflow_execution_id: str, failed_task_types: Any = ()) -> None:
        self.cleared.append((workflow_execution_id, set(failed_task_types)))


class WithTenant(Counted):
    def get_circuit(self, workflow_execution_id: str, task_type: str, tenant: str = "unset") -> Any:
        self.got.append((workflow_execution_id, task_type, tenant))
        return self.own.get_circuit(workflow_execution_id, task_type)

    def clear_workflow_circuits(
        self, workflow_execution_id: str, failed_task_types: Any = (), tenant: str = "unset"
    ) -> None:
        self.cleared.append((workflow_execution_id, set(failed_task_types), tenant))


class AnyKeyword(Counted):
    def get_circuit(self, **given: Any) -> Any:
        self.got.append((given["workflow_execution_id"], given["task_type"], given["tenant"]))
        return self.own.get_circuit(given["workflow_execution_id"], given["task_type"])

    def clear_workflow_circuits(self, workflow_execution_id: str, failed_task_types: Any, **given: Any) -> None:
        self.cleared.append((workflow_execution_id, set(failed_task_types), given["tenant"]))


def test_a_factory_without_the_tenant_runs_and_clears_as_before(repository: Any, queue: Any) -> None:
    factory = WithoutTenant()
    engine = Engine(repository, queue, {"broken": Broken()}, circuit_factory=factory)
    lenient = {"continuePipelineOnFailure": True}
    wf = engine.run([stage("a", "mark"), stage("b", "broken", {"a"}, lenient), stage("c", "mark", {"b"})])
    assert wf.status == S.SUCCEEDED and engine.mark.ran == ["a", "c"] and not engine.errors, show(wf, engine)
    assert factory.got == [(wf.id, "mark"), (wf.id, "broken"), (wf.id, "mark")]
    assert factory.cleared == [(wf.id, {"broken"})]


@pytest.mark.parametrize("kind", [WithTenant, AnyKeyword])
def test_a_factory_with_the_tenant_gets_the_one_of_the_workflow(repository: Any, queue: Any, kind: Any) -> None:
    factory = kind()
    engine = Engine(repository, queue, {}, circuit_factory=factory)
    wf = engine.run([stage("a", "mark")])
    assert wf.status == S.SUCCEEDED and engine.mark.ran == ["a"], show(wf, engine)
    assert factory.got == [(wf.id, "mark", wf.tenant)]
    assert factory.cleared == [(wf.id, set(), wf.tenant)]


def test_an_error_of_the_factory_ends_the_task_with_its_text(repository: Any, queue: Any) -> None:
    class Failing(WithoutTenant):
        def get_circuit(self, workflow_execution_id: str, task_type: str) -> Any:
            raise TypeError("the factory has no circuit")

    engine = Engine(repository, queue, {}, circuit_factory=Failing())
    wf = engine.run([stage("a", "mark"), stage("b", "mark", {"a"})])
    assert wf.status == S.TERMINAL and not engine.mark.ran, show(wf, engine)
    failed = by_ref(wf, "a")
    assert failed.status == failed.tasks[0].status == S.TERMINAL
    assert "the factory has no circuit" in f"{failed.context} {failed.tasks[0].task_exception_details}"
