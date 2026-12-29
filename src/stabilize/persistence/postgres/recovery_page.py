"""PostgreSQL: one page of workflows for recovery in at most six statements."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from stabilize.dag.concurrency import CANCEL_CLAIM_PREFIX
from stabilize.persistence.columns import select_list
from stabilize.persistence.postgres.converters import row_to_execution, row_to_stage
from stabilize.persistence.postgres.queries import load_tasks_for_stages
from stabilize.persistence.postgres.signals import ENGINE_REFUSALS, SIGNAL_TABLE
from stabilize.persistence.recovery_page import RecoveryPage, cancelable_owners, running_claims

if TYPE_CHECKING:
    from stabilize.models.stage import StageExecution

_PIPELINE = select_list("pipeline_executions", "postgres")
_STAGE = select_list("stage_executions", "postgres")


def load_recovery_page(store: Any, execution_ids: list[str]) -> RecoveryPage:
    page = RecoveryPage()
    if not execution_ids:
        return page
    scope = {"ids": list(execution_ids), "tenant": store.tenant}
    with store._borrow() as conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT {_PIPELINE} FROM pipeline_executions WHERE id = ANY(%(ids)s) AND stabilize_tenant = %(tenant)s",
            scope,
        )
        by_id = {}
        for row in cur.fetchall():
            workflow = row_to_execution(row)
            workflow.stages = []
            by_id[workflow.id] = workflow
        cur.execute(
            f"SELECT {_STAGE} FROM stage_executions "
            "WHERE execution_id = ANY(%(ids)s) AND stabilize_tenant = %(tenant)s ORDER BY id",
            scope,
        )
        stages: list[StageExecution] = []
        for row in cur.fetchall():
            owner = by_id.get(cast("dict[str, Any]", row)["execution_id"])
            if owner is None:
                continue
            stage = row_to_stage(row)
            stage.execution = owner
            owner.stages.append(stage)
            stages.append(stage)
        load_tasks_for_stages(cur, stages, store.tenant)
        page.workflows = [by_id[i] for i in execution_ids if i in by_id]
        claims = running_claims(page.workflows)
        if claims:
            cur.execute(
                "SELECT message_id FROM processed_messages "
                "WHERE message_id = ANY(%(claims)s) AND stabilize_tenant = %(tenant)s",
                {"claims": claims, "tenant": store.tenant},
            )
            page.processed_claims = {str(cast("dict[str, Any]", row)["message_id"]) for row in cur.fetchall()}
        owners = cancelable_owners(page.workflows)
        if owners:
            page.cancel_requests = read_cancel_requests(cur, owners, store.tenant)
    page.signalled = _signalled(store, scope)
    return page


def read_cancel_requests(cur: Any, execution_ids: list[str], tenant: str) -> set[str]:
    """Ids of the stages of *execution_ids* with a cancel that was requested and not yet handled."""
    cur.execute(
        "SELECT stage_id FROM stage_claims WHERE execution_id = ANY(%(ids)s) "
        "AND left(claim_key, %(length)s) = %(prefix)s AND stabilize_tenant = %(tenant)s",
        {
            "ids": list(execution_ids),
            "length": len(CANCEL_CLAIM_PREFIX),
            "prefix": CANCEL_CLAIM_PREFIX,
            "tenant": tenant,
        },
    )
    return {str(cast("dict[str, Any]", row)["stage_id"]) for row in cur.fetchall()}


def _signalled(store: Any, scope: dict[str, Any]) -> dict[tuple[str, str], int]:
    if not store.supports_signal_storage():
        return {}
    try:
        with store._borrow() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT execution_id, stage_ref_id, (EXTRACT(EPOCH FROM max(created_at)) * 1000)::bigint AS ms "
                    f"FROM {SIGNAL_TABLE} WHERE execution_id = ANY(%(ids)s) AND consumed = FALSE "
                    "AND stabilize_tenant = %(tenant)s GROUP BY execution_id, stage_ref_id",
                    scope,
                )
                rows = cur.fetchall()
            conn.rollback()
    except ENGINE_REFUSALS:
        raise
    except Exception as exc:
        store._signal_storage_unusable(exc)
        return {}
    out: dict[tuple[str, str], int] = {}
    for row in rows:
        values = cast("dict[str, Any]", row)
        out[(str(values["execution_id"]), str(values["stage_ref_id"]))] = int(values["ms"])
    return out
