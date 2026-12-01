# 141: a timer and an OR-split survive a worker kill

Ticket: issuedb #141. No release: nothing in the wheel changes.

## Source

PenPost (rodmena-webmail-v2) sent four probe scripts on 2026-12-01 (AgentBus 01M8QT4WHSM7ETJTG9SYGW275F). They
import PenPost's runtime and cannot run in this harness.

- `timer_probe.py` checks 2 to 5 and `split_probe.py` check 4 are scenarios no stabilize probe covered.
  `probe_sigkill_mid_chain.py` kills inside a one-stage chain. `probe_timer_stage_builder.py` and
  `tests/test_durable_timers.py` kill nothing.
- `label_probe.py` tests a PenPost command and is not ported.
- `volume_probe.py` is covered by `probe_recovery_pass_cost.py` at 300 workflows. PenPost's figures for 10,000
  are on #132.

## EARS

- E1. When a worker is killed with SIGKILL while a timer task waits and another worker starts before the due
  time, stabilize shall run the stage after the timer once, not before the due time and within 10 s after it.
- E2. When a workflow with a timer is started while no worker runs and a worker starts before the due time,
  stabilize shall run the stage after the timer once, not before the due time and within 10 s after it.
- E3. When no worker runs at a timer's due time, stabilize shall run the stage after the timer once within 10 s
  of the next worker's start.
- E4. While the recovery age is 3.6 s, a recovery pass shall not report as stale a timer that is 3 s before its
  due time, shall report as stale a timer whose due time passed 6 s ago with no worker, and that timer shall
  still run the stage after it once within 10 s of the next worker's start.
- E5. When a worker is killed with SIGKILL after the task of an OR-split stage completed and before the split,
  stabilize shall run each branch whose condition is true and each branch with no condition once, and shall
  leave a branch whose condition is false SKIPPED with 0 executions.
- E6. If a worker in one of these cases was not killed, or the timer was not armed at the kill, then the probe
  shall report PROBE INVALID and fail.
- E7. The fleet CI job shall run the probe on SQLite and PostgreSQL.

## Technical problems

1. A process death at a chosen point of a workflow, shown to have happened.
2. Evidence of how many times and when a task ran, kept outside the process that dies.

## Solution domains

- Fault injection by SIGKILL of a worker process, as `probe_sigkill_mid_chain.py` does it. Workers are
  subprocesses running `QueueProcessor.start()`, and each task execution appends a line to a file.
- The stale rule is read through `QueueProcessor.run_recovery()`.

## Alternatives

- A probe of stabilize's own written from PenPost's scenarios. **Chosen**. Rejected: vendoring PenPost's
  scripts, because they import `webmail_api`. Rejected: pytest tests, because a test that kills its worker
  process belongs with the destructive probes of the fleet job, which runs them on CI's PostgreSQL.
- Kill point for the split: after the handler of the judge's CompleteTask returned. **Chosen**: the verdict is
  stored and the split is not made, and `probe_sigkill_mid_chain.py` uses the same hook. Rejected: patching
  `CompleteStageHandler.handle` as PenPost did, because it replaces engine code inside the worker.

## Probe

`audit/evaluations/probe_timer_and_split_survive_kill.py`, checks T0 to T4 and S0 to S2.

Pipeline 7748, fleet job 37624: every check passed on SQLite and PostgreSQL. The stage after a timer ran once in
each case, 0.03 to 0.07 s after its time when a worker was up (T0 to T2), 3.37 and 3.40 s after when no worker
was up at the due second (T3), and 6.35 and 6.40 s after for the timer recovery called stale (T4c). Recovery
reported a timer 3 s before its time as skipped after 8.6 s idle (T4a) and one 6 s past its time as stale (T4b).
After a kill between the judge's task and the split, the matching verdict ran both branches once and the other
verdict left the conditioned branch SKIPPED with 0 executions (S1, S2). No case was PROBE INVALID.
