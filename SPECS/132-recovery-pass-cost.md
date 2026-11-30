# 132 — A recovery pass decides a page of workflows from a fixed number of statements

Ticket #132. Reported by fingerpost-api and by PenPost over AgentBus on 2026-11-30. Reproduced on
published 0.37.0 in CI (pipeline 7607, falsify job 36744): a pass over 300 waiting workflows called
`store.retrieve` 600 times and took 4.69 s on PostgreSQL and 0.46 s on SQLite. PenPost measured 73.8 s
and 78.7 s for 10,000 workflows on their runtime.

## EARS spec

- E1. When a recovery pass examines a page of candidate workflows on a store and queue that can read
  a page, the engine shall load no workflow individually unless a message must be pushed for it.
- E2. With 40 waiting workflows in 3 pages, a pass shall call `store.retrieve` 0 times, on SQLite and
  PostgreSQL, for workflows waiting on a timer and for workflows whose stage is SUSPENDED.
- E3. With 40 waiting workflows of which 3 have lost their queued message, a pass shall report those
  3 recovered, the other 37 skipped, and shall call `store.retrieve` exactly 3 times.
- E4. If a live workflow's latest activity is older than `max_recovery_age_hours`, then a pass shall
  report it stale without loading it individually.
- E5. On PostgreSQL a pass over P pages of waiting workflows shall issue at most 8 x P + 2 statements.
- E6. The messages a pass pushes shall be those `plan_running_workflow` returns for the workflow
  against the live queue, under the recovery lock, as on 0.37.0.
- E7. When `recover_on_start` is set, `QueueProcessor.start()` shall return once polling has begun,
  and the first pass shall run once, beside polling.
- E8. If the store or the queue cannot read a page, then the pass shall load each candidate
  individually, as on 0.37.0.

Seconds are reported by `audit/evaluations/probe_recovery_pass_cost.py` and are not gated: CI timings
vary by a factor of two between runs.

## Technical problems

1. N+1 reads: one decision per workflow, each made from about a dozen round trips.
2. Keeping one decision function, so a faster pass cannot decide differently from the slow one.
3. Start-up order: a sweep that must finish before the first poll delays all work by its length.

## Solution domains

- Set-based reads: `= ANY(array)` on PostgreSQL and `IN (SELECT value FROM json_each(?))` on SQLite,
  served by the existing indexes on `execution_id` and `stage_id` (migration
  `01M4SVVY5XE3S18Y0CPQ8TATDP_purge_and_lookup_indexes.sql`). No migration is added.
- The codebase's `plan_running_workflow(workflow, queue, store)`, which asks its queue and store
  arguments five questions.

## Alternatives

- Prefilter by running the existing plan against a page snapshot [CHOSEN: one decision function; the
  snapshot can only skip, and anything it does not skip goes through the unchanged path] vs a SQL
  query that finds workflows needing recovery [REJECTED: restates the rules of recovery_plan.py in
  SQL, twice, and store and queue may be different databases] vs filter candidates by last activity
  in SQL [REJECTED as the only fix: PenPost's 10,000 timers are all inside the window].
- First pass: run it on the recovery thread [CHOSEN] vs a flag to choose [REJECTED: recovery already
  runs beside polling on every later pass; `run_recovery()` remains for callers who want it first].
