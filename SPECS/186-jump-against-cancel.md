# #186: A jump undoes a cancel or a failure of the stage it leaves

- Ticket: issuedb #186
- Status: in-progress

## EARS SPEC

- [REQ-01] If a parent of the jumping stage has been canceled or has ended, then the engine shall ignore the jump.
  - Why: finding 16 of the auditor (01MB16B8ZFZYNG51DYT6SMVAC2): the jump ended the canceled parent `SUCCEEDED` and ran its target.
- [REQ-02] If a parent of the jumping stage is canceled while the jump is handled, then the engine shall ignore the jump.
- [REQ-03] If a region cancel of the jumping stage or a parent of it is waiting, then the engine shall ignore the jump.
  - Why: a jump deletes the waiting messages of the stages that it changes, and the cancel was one of them.
- [REQ-04] If a jump resets another stage whose region cancel is waiting, then the engine shall request that cancel again.
- [REQ-05] If a synthetic stage beside the jumping one has failed, then the engine shall end the jumping stage `CANCELED`.
- [REQ-06] If a synthetic stage beside the jumping one has failed, then the engine shall not run the target of the jump.
  - Why: the parent ended `SUCCEEDED` or `FAILED_CONTINUE`, and the workflow hid the failure.
- [REQ-07] When an on-failure stage jumps, the engine shall apply REQ-05 and REQ-06 to the other on-failure stages only.
  - Why: an on-failure stage handles the failure of the rest.
- [REQ-08] When two synthetic stages of one parent jump out of it, the engine shall carry out the first jump only.
- [REQ-09] The guide shall state the rules of REQ-01 to REQ-08.

## SYNTHESIS

### Technical Problems

1. A decision about a stage is applied after the scope around that stage has ended (REQ-01, REQ-02, REQ-08).
2. A reset deletes a request that another actor has made and nobody has handled yet (REQ-03, REQ-04).
3. Two ends of one scope compete, a failure and an exit (REQ-05 to REQ-07).

### Solution Domains

- Check inside the transaction that writes: the jump reads its stage and each parent again there (1).
- Durable intent: the claim `cancel:<stage>` of a region cancel tells whether a cancel is still waiting (2).
- Structured concurrency: a failure of one child decides over the scope (3).

### Alternatives

- Check only the parent that makes the jump [REJECTED: REQ-01, a nested child has several parents] vs check each parent up to the outermost [CHOSEN].
- Keep the waiting `CancelStage` message out of the deletion [REJECTED: the claim would be gone and a recovery could not send it again] vs request it again with its claim [CHOSEN].
- Carry out the jump and end the parent `FAILED_CONTINUE` [REJECTED: REQ-06, a failure that nobody handled would let the workflow succeed] vs let the failure decide [CHOSEN].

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
