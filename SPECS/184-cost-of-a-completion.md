# #184: The end of a stage costs quadratic work in large workflows

- Ticket: issuedb #184
- Status: in-progress

## EARS SPEC

- [REQ-01] When a `CompleteWorkflow` message is handled, the `CompleteWorkflowHandler` shall compute the cut-off stages at most once to find missed joins.
  - Why: 0.42.0 computed them once for each stage. With 2,000 stages one message took 157 ms of CPU time without a stopped stage, and 5.2 s with 1,000 stopped ones. A workflow with 2,000 last stages sends 2,000 such messages.
- [REQ-02] While a workflow has no undecided discriminator and no undecided N-of-M join, the `CompleteWorkflowHandler` shall not compute the cut-off stages to find missed joins.
- [REQ-03] The engine shall decide the same joins as missed as before this change.

## SYNTHESIS

Solution domain: reachability in the stage graph; concept: one traversal for all joins of a check, with the result shared. A cache on the workflow object was rejected, because the statuses change between two checks.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
