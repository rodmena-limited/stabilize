# 133 — Comments and docs that promised what the code does not do

Ticket #133. Reported by fingerpost-api and PenPost on 2026-11-30. Confirmed by reading 0.37.0.

## EARS spec

- E1. The description of `stabilize.audit` shall name only the events `audit()` is called for: a
  workflow start, from `handlers/start_workflow.py` and `handlers/start_waiting_workflows.py`.
- E2. The processor config shall not name a `RunTaskHandler(task_lease=...)` argument. It shall name
  `STABILIZE_TASK_LEASE`.
- E3. The flow control guide shall state that with `keepWaitingPipelines` false, the default, a freed
  slot starts the waiting workflows that fit and cancels the others.

## Alternatives

- Audit: make the description true [CHOSEN] vs emit audit lines for cancel, pause and resume
  [REJECTED here: the event store already records them, and a second trail is a feature to decide on
  its own].
- `SignalStage(persistent=False)` as the message default [KEPT]: a directly built SignalStage is the
  transient trigger (WCP-23), `send_signal` defaults to the persistent one (WCP-24), and engine code
  passes `persistent=True` where it means it. Changing the default would turn existing transient
  pushes into buffered signals.
