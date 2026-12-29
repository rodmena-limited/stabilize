"""What one recovery pass reads about a page of workflows, loaded with a fixed number of statements."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from stabilize.models.stage.stage import CLAIM_MESSAGE
from stabilize.models.status import WorkflowStatus

if TYPE_CHECKING:
    from stabilize.models.workflow import Workflow


@dataclass
class RecoveryPage:
    """Workflows with their stages and tasks, and the store facts recovery asks about each.

    Attributes:
        workflows: The workflows found, in the order their ids were given.
        signalled: (execution id, stage ref_id) to the epoch millisecond of its newest unconsumed signal.
        processed_claims: The claim message ids of RUNNING stages that are marked processed.
        cancel_requests: Ids of the stages with a cancel that was requested and not yet handled.
    """

    workflows: list[Workflow] = field(default_factory=list)
    signalled: dict[tuple[str, str], int] = field(default_factory=dict)
    processed_claims: set[str] = field(default_factory=set)
    cancel_requests: set[str] = field(default_factory=set)


def running_claims(workflows: list[Workflow]) -> list[str]:
    """The claim message ids recorded on the RUNNING stages of *workflows*."""
    claims = []
    for workflow in workflows:
        for stage in workflow.stages:
            claim = stage.context.get(CLAIM_MESSAGE) if stage.status == WorkflowStatus.RUNNING else None
            if isinstance(claim, str) and claim:
                claims.append(claim)
    return claims


def cancelable_owners(workflows: list[Workflow]) -> list[str]:
    """Ids of the *workflows* with an unfinished stage in a cancel region."""
    return [w.id for w in workflows if any(s.cancel_region and not s.status.is_complete for s in w.stages)]
