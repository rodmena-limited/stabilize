# #183: Second set of findings of the demo: joins, jumps, regions, hooks and instance numbers

- Ticket: issuedb #183
- Status: in-progress

Source: `FINDINGS_FOR_NEXT_RELEASE.md` of the auditor's demo, 2026-12-29, findings 2 to 6 and 14 on published 0.42.0.
Findings 1 and 7 to 13 are #180 and #179.

## EARS SPEC

- [REQ-01] If a stopped branch leaves a `DISCRIMINATOR` join without any branch, then the `CompleteWorkflowHandler` shall end that join `TERMINAL`.
  - Why: a discriminator is a 1-of-M join, and #180 gave this rule to `N_OF_M`. 0.42.0 ends the workflow `SUCCEEDED`.
- [REQ-02] If one stopped stage before the split keeps every branch from the join, then the `CompleteWorkflowHandler` shall leave the join `NOT_STARTED`.
- [REQ-03] When a forward jump is applied, the `JumpToStageHandler` shall mark each unstarted stage `SKIPPED` between source and target that only the jump passes.
  - Why: "only the jump passes" means that its followers are the target or stages the jump skips. 0.42.0 runs such a join after the target that it leads to.
- [REQ-04] While a stage outside the jump waits for a join between source and target, the `JumpToStageHandler` shall leave that join to its other branches.
- [REQ-05] If a multi-merge stage between source and target has already run, then the `JumpToStageHandler` shall let it start no further run.
- [REQ-06] While a dynamic parent can add instances to a join between source and target, the `JumpToStageHandler` shall not skip that join.
  - Why: a skipped join makes `add_multi_instance` refuse the next instance of a parent that still runs.
- [REQ-07] When a task hook or a finalizer commits its own store transaction with a push, the `QueueProcessor` shall report no broken delivery.
  - Why: a hook runs after the commit of the handler. `SubWorkflowTask.on_cancel` cancels its child there.
- [REQ-08] If a handler commits a push without the mark of its message, then the `QueueProcessor` shall report a broken delivery.
- [REQ-09] If a region is canceled and every other stage completes, then the `CompleteWorkflowHandler` shall end the workflow `SUCCEEDED`.
- [REQ-10] If a stage never starts because it waits for a canceled stage, then the `CompleteWorkflowHandler` shall end the workflow `CANCELED`.
- [REQ-11] If no last stage of the workflow ran to its end, then the `CompleteWorkflowHandler` shall end a workflow with a canceled region `CANCELED`.
  - Why: a workflow whose whole work was withdrawn has not succeeded. A last stage is one that no stage waits for.
- [REQ-12] When an instance is added to a stage with `initial_count` instances, the added instance shall take the number after the last initial one.
- [REQ-13] When the first instance is added to a stage without initial instances, the added instance shall take the number 1.
  - Why: the guide documents these names, and applications read stages by them.
- [REQ-14] If the number of an added instance is taken, then the added instance shall take the next one.
  - Why: 0.42.0 numbered one higher, so a workflow in flight during the upgrade can hold that name.
- [REQ-15] The installation guide shall name the system package that gives `psycopg` its `libpq`.
  - Why: finding 14. `stabilize[postgres]` in `python:3.12-slim` fails at `import psycopg`.
- [REQ-16] While a region has a canceled stage, the `CompleteWorkflowHandler` shall count each stage of that region that waits behind a halted stage as `CANCELED`.
  - Why: `CancelRegion` sends one `CancelStage` for each stage, and another worker can handle `CompleteWorkflow` between two of them. On 0.42.0 the ending of 230 of 3,571 drawn workflows depended on the order.
- [REQ-17] If a region is canceled after the workflow has ended, then the `CancelStageHandler` shall leave the status of the workflow unchanged.

## SYNTHESIS

### Technical Problems

1. A join that needs one of M branches is decided by a rule that names only `N_OF_M` (REQ-01, REQ-02).
2. A forward jump moves a token past a synchronising stage that still waits for the other tokens (REQ-03 to REQ-06).
3. Pushes of code that runs after the commit are counted as pushes of the handler (REQ-07, REQ-08).
4. The status of the workflow does not separate a withdrawn part from a canceled workflow (REQ-09 to REQ-11).
5. Two numbering rules meet in one name space (REQ-12 to REQ-14).
6. One decision is split over several messages, and a reader can see it half done (REQ-16, REQ-17).

### Solution Domains

- Workflow patterns WCP-9, WCP-30 (joins), WCP-25 (cancel region: the rest of the case goes on) and WCP-15.
- Dead path elimination for 2: the join between source and target gets no token that anything waits for, so it is skipped with the path.
- The existing `delivery_exempt()` block for 3.
- For 6, the reader completes the decision: what is certain to follow counts as done.

### Alternatives

- Forward jump: skip the join when only the target waits for it [CHOSEN: the guide says that a forward jump marks the stages it passes as `SKIPPED`] vs refuse the jump [REJECTED: it ends workflows that complete today] vs cancel the other branch [REJECTED: the branch may have effects that its author wants, and REQ-04 needs it].
- Region: `SUCCEEDED` when nothing waited for the region [CHOSEN: WCP-25] vs `SUCCEEDED` always [REJECTED: stages that never ran would be hidden, REQ-10] vs a new status [REJECTED: every reader of the status would have to learn it].
- Hooks: let `delivery_exempt()` cover committed transactions and wrap the hooks in it [CHOSEN: also covers hooks of applications] vs wrap `SubWorkflowTask` only [REJECTED: `record_committed` ignores the block, so it would change nothing].
- Instance number: the count, or the next one when it is 0 or taken [CHOSEN: keeps the documented names] vs always the count, as the auditor proposed [REJECTED: renames `_instance_1`, and gives a taken name to workflows that 0.42.0 has started].
- Half canceled region: count its waiting stages as canceled in the decision [CHOSEN: changes no stored row and needs no message] vs let `CompleteWorkflow` wait until each `CancelStage` is handled [REJECTED: a lost message would keep the workflow open] vs cancel all stages in the transaction of `CancelRegion` [REJECTED: running stages need their hooks, and a mixed fleet would see two rules].
- `libpq`: name the system package in the guide [CHOSEN: the director's rule of 2026-12-28 is plain `psycopg` on the system's `libpq`] vs depend on `psycopg[binary]`, as the auditor proposed [REJECTED: that rule; the bundled copy is also not updated with the system].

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
