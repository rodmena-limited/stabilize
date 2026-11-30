# 139: the lock heartbeat renews every third of the lock duration

Ticket: issuedb #139. Release: 0.38.0. Found while fixing #138.

## EARS

- E1. While a handler runs, the processor shall renew its message's queue lock every third of the queue's
  `lock_duration`, unless `lock_heartbeat_interval_seconds` is set. Threshold: with the default 60 s lock a
  renewal is due every 20 s.
- E2. If one renewal is delayed by 0.58 of the lock duration, then the processor shall still hold the lock and
  the message shall be delivered once. Threshold: lock 4.0 s, renewal delayed 2.33 s, handler 5.0 s, 1 handler
  start.
- E3. If no renewal lands for a whole lock duration, then the queue shall deliver the message again.
- E4. The guide shall state the bound: a renewal can land up to two thirds of `lock_duration` late before the
  lock ends.

## Technical problem

A lease is lost when the gap between two renewal writes exceeds the lease. The gap is the renewal interval plus
the delay of one renewal. The tolerated delay is `lock_duration` minus the interval.

## Solution domain

Lease renewal at a third of the TTL. `TaskLeaseManager` already renews at a third (#136).

## Alternatives

- A third of the lock. **Chosen**: the tolerated delay rises from 30 s to 40 s at the default, for one more
  write per minute per running handler.
- A tenth of the lock. Rejected: six writes a minute per running handler for 6 s more.
- Leave it at half and document the bound. Rejected by the director on 2026-11-30.

## Call sites checked

`start_lock_heartbeat` is called from `queue/processor/submission.py` and `queue/processor/drain.py`. Both pass
the queue and the config and use only the returned stop event. `tests/test_audit_heartbeat.py` sets its own
interval.

## Verification

- `tests/test_lock_heartbeat_margin.py`: three tests, with the third as the control for E3.
- Red on 0.37.0: two entries in `audit/evaluations/expect/0.37.0.tests`.
- Three stored mutant diffs in `audit/redproof/manual/`.

## Not covered

A worker that cannot renew for more than two thirds of the lock duration still loses the lock. The message is
then delivered to another worker, and a task's side effect can run a second time. The stability guide lists
this case, and the task lease excludes it.
