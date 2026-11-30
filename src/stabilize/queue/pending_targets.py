"""Which workflows, stages and tasks have a queued message, read for many workflows with one statement."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class PendingTargets:
    """The ids named by the queued messages of a set of workflows, messages being handled included."""

    executions: set[str] = field(default_factory=set)
    stages: set[str] = field(default_factory=set)
    tasks: set[str] = field(default_factory=set)

    def add(self, execution_id: object, stage_id: object, task_id: object) -> None:
        if isinstance(execution_id, str) and execution_id:
            self.executions.add(execution_id)
        if isinstance(stage_id, str) and stage_id:
            self.stages.add(stage_id)
        if isinstance(task_id, str) and task_id:
            self.tasks.add(task_id)
