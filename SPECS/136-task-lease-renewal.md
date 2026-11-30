# 136 — A task lease lasts as long as its task

Ticket #136. Read from the source by PenPost on 2026-11-30. Reproduced on published 0.37.0 in CI
(pipeline 7607, falsify job 36744): another owner acquired a lease 2.6 s after it was taken with a 1 s
TTL and not released, and took the lease of a task that was still running.

## EARS spec

- E1. While a TaskLeaseManager holds a lease it has acquired and not released, the engine shall extend
  the lease every third of the TTL.
- E2. A second owner shall not acquire a lease 2.6 s after it was taken with a 1 s TTL while the first
  owner still holds it, at the manager and for a task run by RunTaskHandler.
- E3. When `TaskLeaseManager.close()` is called, the engine shall stop extending that manager's
  leases, and another owner shall be able to acquire each of them once one TTL has passed.
- E4. The default TTL shall be 300 s. `STABILIZE_TASK_LEASE_TTL_SECONDS` shall override it and shall
  be refused when it is not a positive number.
- E5. If a RunTask finds its task's lease held by another owner, then the engine shall not run the
  task, and shall log that at INFO with the TTL.
- E6. If a renewal finds the lease is no longer held by its owner, then the engine shall log an ERROR
  and count `stabilize.task_lease.lost`.

## Technical problems

1. A lease whose length is fixed in advance for work whose length is not known.
2. Liveness of the holder as seen by other workers.

## Solution domains

- Leases with renewal (Gray and Cheriton, 1989): the holder extends, and the TTL bounds how long a
  dead holder is believed.
- The manager's own `acquire`, which already extends for the same owner.

## Alternatives

- Renewal thread per manager [CHOSEN: one thread, one UPDATE per held lease per interval] vs a timer
  per running task [REJECTED: one thread per task] vs piggyback on the processor's queue-lock
  heartbeat [REJECTED: the processor does not know about leases, and the handler owns the manager].
- Lease held by another owner: keep dropping the RunTask [CHOSEN: a live holder continues the task; a
  re-queued copy would fork a polling task into two chains] vs re-queue it with a delay [REJECTED for
  that reason].
- Default TTL 300 s [CHOSEN: with renewal the TTL only bounds recovery after a crash] vs keep 3600 s
  [REJECTED: a crashed worker's task would still wait an hour].
