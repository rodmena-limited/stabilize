# 134 — Delivery state on threads with no delivery; `TaskResult.suspend(wake_after=...)`

Ticket #134. Reported by ci-conductor over AgentBus on 2026-11-30 (signed). Reproduced on published
0.37.0 in CI (pipeline 7607, falsify job 36744): 50 pushes from a task left 50 entries, and 200
`Orchestrator.start` calls on one application thread left 200.

## EARS spec

- E1. While no delivery is active on a thread, the engine shall not keep committed marks, committed
  pushes or bare pushes for that thread.
- E2. After N pushes from a thread with no active delivery, that thread's delivery state shall hold 0
  more entries than before. Measured for N = 50 and N = 2000 from `Task.execute`, bare and
  transactional, and for 200 `Orchestrator.start` calls, on SQLite and PostgreSQL.
- E3. While a delivery is active on a thread, a bare push shall still be recorded and reported as
  "pushed outside any store transaction".
- E4. When a task returns `TaskResult.suspend(wake_after=d)` and no signal is waiting, the engine shall
  queue one transient SignalStage for the stage, due after d, in the transaction that stores the stage
  SUSPENDED.
- E5. When that wake is delivered, the task shall run again with `_signal_name` equal to `wake_signal`
  (default "wake") and `_signal_data` equal to `{}`, and the stage context shall hold no `_wake_*` key.
- E6. If a signal resumes the stage before the wake is due, then the engine shall drop that wake when
  it arrives, and it shall not resume a later suspension of the stage.
- E7. If a suspended stage's wake is due and no message for the stage is queued, then a recovery pass
  shall push the wake again.
- E8. `TaskResult.suspend()` with no `wake_after` shall queue nothing, as on 0.37.0.

## Technical problems

1. Per-thread bookkeeping whose lifetime is one delivery, written from threads that never begin one.
2. A timeout on a wait for an external event, armed atomically with the wait.
3. Telling a current timeout from one armed by an earlier wait.

## Solution domains

- The module's own rule for events: `record_bare_event` already records only while a delivery is
  active.
- WCP-23 transient trigger for the wake; the transactional outbox the engine already uses to push a
  message with a state change (`TransactionHelper.execute_atomic(within=...)`).
- Fencing by token: the stage context holds the token of the wake armed for the current suspension.

## Alternatives

- State growth: record only while a delivery is active [CHOSEN: nothing reads what is recorded
  otherwise] vs clear on a timer or cap the lists [REJECTED: keeps writing data no one reads] vs
  propagate the delivery to the bulkhead thread and check task pushes [REJECTED: a task's push cannot
  share the handler's transaction, so every such push would be a false report].
- Timed wake: `suspend(wake_after=)` [CHOSEN: armed in the SUSPENDED transaction] vs a `delay` on
  `send_signal` [REJECTED: the task's push commits before SUSPENDED is written, and a transient signal
  for a stage that is not suspended is discarded] vs documenting `delivery_exempt` as public
  [REJECTED: same race, and it exposes delivery bookkeeping].
- Token carrier: `signal_data` of the wake, stripped on delivery [CHOSEN: no new message field, so a
  0.37.0 processor in a mixed fleet can still decode the message] vs a new `SignalStage` field
  [REJECTED: mixed-fleet decode risk].
