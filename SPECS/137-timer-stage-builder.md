# 137 — A stage typed `timer` waits

Ticket #137. Reported by PenPost on 2026-11-30. Reproduced on published 0.37.0 in CI (pipeline 7607,
falsify job 36744): the stage after a taskless timer stage ran 0.15 s after start with a 1.5 s timer.

## EARS spec

- E1. When a stage of type `timer` lists no tasks, the engine shall give it one `TimerTask`.
- E2. A stage after a taskless timer stage with `duration_seconds` 1.5 shall start no earlier than
  1.5 s after the workflow starts.
- E3. If a taskless timer stage has neither `until` nor `duration_seconds`, then the stage shall fail
  and the stage after it shall not run.
- E4. Every name in `stabilize.tasks.builtins.BUILTIN_ALIASES` shall have a registered stage builder.

## Solution domain and alternatives

- The codebase's `WaitStageBuilder`, which does the same for `wait`.
- A builder for `timer` [CHOSEN: `docs/guide/tasks.rst` already shows a taskless `type="timer"` stage
  as a timer] vs an error for a taskless stage typed with a builtin task name [REJECTED: PenPost's
  ask, but the type would still not do what it reads as] vs leaving the warning [REJECTED: the next
  stage runs early and the workflow reports SUCCEEDED].
