"""Which workflows, stages and tasks have a queued message, read for many workflows with one statement."""

from __future__ import annotations

from dataclasses import dataclass, field

ENDING_TYPES = frozenset({"CancelWorkflow", "CancelStage", "CompleteWorkflow"})
STAGE_END_TYPES = frozenset({"CancelStage", "SkipStage"})


@dataclass
class PendingTargets:
    """What the queued messages of a set of workflows name, messages being handled included.

    Attributes:
        executions: Workflows named by a message other than a RunTask or a SignalStage.
        stages: Stages named by a message other than a SignalStage.
        tasks: Tasks named by a message.
        completions: Workflows with a queued CompleteWorkflow.
        endings: Workflows with a queued CancelWorkflow, CancelStage or CompleteWorkflow.
        stage_ends: Stages with a queued CancelStage or SkipStage.
        continued: Stages with a queued ContinueParentStage.
        signal_rows: Stored signals that a queued SignalStage delivers.
        wakes: Tokens of the queued wakes.
    """

    executions: set[str] = field(default_factory=set)
    stages: set[str] = field(default_factory=set)
    tasks: set[str] = field(default_factory=set)
    completions: set[str] = field(default_factory=set)
    endings: set[str] = field(default_factory=set)
    stage_ends: set[str] = field(default_factory=set)
    continued: set[str] = field(default_factory=set)
    signal_rows: set[int] = field(default_factory=set)
    wakes: set[str] = field(default_factory=set)

    def add(
        self,
        execution_id: object,
        stage_id: object,
        task_id: object,
        message_type: object = "",
        signal_row_id: object = None,
        wake_id: object = None,
    ) -> None:
        if message_type == "SignalStage":
            self._add_signal(signal_row_id, wake_id)
            return
        if isinstance(execution_id, str) and execution_id:
            if message_type != "RunTask":
                self.executions.add(execution_id)
            if message_type == "CompleteWorkflow":
                self.completions.add(execution_id)
            if message_type in ENDING_TYPES:
                self.endings.add(execution_id)
        if isinstance(stage_id, str) and stage_id:
            self.stages.add(stage_id)
            if message_type in STAGE_END_TYPES:
                self.stage_ends.add(stage_id)
            if message_type == "ContinueParentStage":
                self.continued.add(stage_id)
        if isinstance(task_id, str) and task_id:
            self.tasks.add(task_id)

    def _add_signal(self, signal_row_id: object, wake_id: object) -> None:
        if isinstance(signal_row_id, (int, str)) and str(signal_row_id).isdigit():
            self.signal_rows.add(int(signal_row_id))
        if isinstance(wake_id, str) and wake_id:
            self.wakes.add(wake_id)
