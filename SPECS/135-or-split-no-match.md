# 135 — An OR-split that matches nothing starts no conditioned branch

Ticket #135. Reported by PenPost (rodmena-webmail-v2) over AgentBus on 2026-11-30. Reproduced on
published 0.37.0 in CI (pipeline 7607, falsify job 36744).

## EARS spec

- E1. If an OR-split evaluates every condition to false, then the engine shall start no downstream
  stage that has a condition, shall store each such stage SKIPPED, and shall let the workflow continue.
- E2. If a split condition cannot be evaluated, then the engine shall treat that branch as not chosen
  and log a warning naming the condition. When no condition can be evaluated, E1 applies.
- E3. A downstream stage with no entry in `split_conditions` shall be started whatever the other
  conditions evaluate to.
- E4. When one or more conditions are true, the engine shall start exactly those branches and skip the
  others, as on 0.37.0.
- E5. A stage that requires only skipped branches shall be SKIPPED, and the workflow shall reach a
  final status. Measured: 5 stages behind an unmatched split all end SKIPPED and the workflow ends
  SUCCEEDED within the 20 s test bound.

No latency threshold applies.

## Technical problems

1. Choice among guarded alternatives when no guard holds.
2. Propagating "not chosen" through the graph so the workflow still ends.

## Solution domains

- Workflow Control-Flow Patterns, WCP-6 Multi-Choice: one or more branches are chosen by their
  conditions.
- The codebase's dead-edge mechanism: a skipped branch gets `PRUNED_FROM` and a StartStage, and
  readiness skips it (`handlers/complete_stage/fan_out.py`, `dag/readiness.py`).

## Alternatives

- No match: skip every conditioned branch [CHOSEN: the engine already does this for the branches a
  partial match leaves out, and the workflow ends] vs fail the split stage [REJECTED: its tasks have
  already succeeded, and the reporter's use is a rule that often matches nothing] vs keep starting
  the first branch [REJECTED: it runs a stage whose guard is false, in an order the store decides].
- An opt-in flag for the old behaviour [REJECTED: a branch with no condition is the documented way to
  have a fallback].

## What the fix found

`_fan_out_in` processed skipped branches only when at least one branch was activated. With the
fallback removed and that left alone, an unmatched split would have pushed nothing and the workflow
would have stayed RUNNING. The skipped loop now runs whenever a branch is skipped.
