# #185: A forward jump runs a stage a second time, and a child stage cannot jump out of its parent

- Ticket: issuedb #185
- Status: in-progress

## EARS SPEC

- [REQ-01] If a stage jumps to a stage behind it that has started, then the engine shall not run that target again.
  - Why: finding 15 of the auditor (01MB0GVZ5E2H2PH1XFZHYAV8EM): the target and the stages behind it ran twice.
- [REQ-02] If a stage jumps to a stage behind it that was skipped, then the engine shall leave the target `SKIPPED`.
- [REQ-03] If the target of a forward jump does not run again, then the engine shall not run a stage behind the target again.
- [REQ-04] If a stage behind the target of a forward jump has run, then the engine shall run the target without that stage.
- [REQ-05] When a jump leaves its target as it is, the engine shall end the jumping stage `SUCCEEDED`.
- [REQ-06] When a jump leaves its target as it is, the engine shall start each stage that waited only for the jumping stage.
- [REQ-07] When a jump leaves its target as it is, the engine shall record `target_had_started` in `_jump_history`.
- [REQ-08] When a jump leaves its target as it is, the engine shall record no `jump.executed` event.
- [REQ-09] If the target starts after the jump was read, then the engine shall apply the jump to the new state.
- [REQ-10] When a stage jumps forward after a restart at or before it, the engine shall run targets older than the restart again.
  - Why: the guide tells users to do this in "Restarting a stage".
- [REQ-11] While a multi-merge target is in the middle of a run, the engine shall delay the jump until that run has ended.
- [REQ-12] When a stage jumps to a stage that is neither before nor behind it, the engine shall run the target again.
  - Why: the guide says that a jump runs its target again.
- [REQ-13] When a synthetic stage jumps back out of its parent, the engine shall run the parent and its synthetic stages again.
- [REQ-14] When a synthetic stage jumps out of its parent and not back, the engine shall end the parent `SUCCEEDED`.
  - Why: nothing told the parent to go on, and the workflow stood still until a recovery sweep.
- [REQ-15] If the tasks of that parent had failed, then the engine shall end the parent `FAILED_CONTINUE`.
- [REQ-16] When a parent is left by a jump, the engine shall end its other unfinished synthetic stages `SKIPPED`.
- [REQ-17] When a synthetic stage jumps out of its parent, the engine shall count the jump on the parent.
  - Why: an on-failure stage is created again in each pass, and a count kept on it starts at zero each time.
- [REQ-18] The guide shall state the rules of REQ-01 to REQ-17.

## SYNTHESIS

### Technical Problems

1. A token arrives at a stage that another token has reached (REQ-01 to REQ-09).
2. A run that is older than a restart has to be told from a newer one (REQ-10).
3. A jump leaves a nested scope whose parent waits for it (REQ-13 to REQ-17).

### Solution Domains

- Workflow patterns WCP-9 and WCP-30: a late branch of a discriminator is absorbed. The target of a forward jump takes that rule (1).
- Causal order by time: the restart stores `_restarted_at`, and a run that began before it is old (2).
- Structured exits: leaving an inner scope ends the scopes between it and the target (3).

### Alternatives

- Ignore each jump to a started target, as the auditor proposed [REJECTED: REQ-10, it breaks the documented jump after a restart] vs ignore it only when no restart came between [CHOSEN].
- Count runs in a generation number per stage [REJECTED: needs a schema change] vs compare the start with `_restarted_at` [CHOSEN].
- Interrupt a multi-merge that is running [REJECTED: its run would be done twice] vs wait for the end of the run [CHOSEN].
- After a jump ahead from a before-stage, run the tasks of the parent [REJECTED: the target is behind these tasks and has started] vs end the parent [CHOSEN: a jump of a task of the parent does the same].
- Parent of a handled failure ends `TERMINAL` [REJECTED: it would cancel the target] vs `SUCCEEDED` [REJECTED: hides the failure] vs `FAILED_CONTINUE` [CHOSEN].

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
- [ ] REQ-08: not verified yet
- [ ] REQ-09: not verified yet
- [ ] REQ-10: not verified yet
- [ ] REQ-11: not verified yet
- [ ] REQ-12: not verified yet
- [ ] REQ-13: not verified yet
- [ ] REQ-14: not verified yet
- [ ] REQ-15: not verified yet
- [ ] REQ-16: not verified yet
- [ ] REQ-17: not verified yet
- [ ] REQ-18: not verified yet
