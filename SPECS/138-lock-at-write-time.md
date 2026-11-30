# 138: a lock or lease runs from when its write lands

Ticket: issuedb #138. Release: 0.38.0.

## How it was found

Pipeline 7616, tests job 36807: `tests/test_lock_heartbeat.py::test_long_handler_does_not_get_message_redelivered`
saw three handler starts at 0 s, 1.147 s and 1.181 s under a 0.3 s lock. The same test passed in the Python 3.11
job of that pipeline and in the 60 pipelines before it. That run is not reproduced. The mechanism is: the probe
`audit/evaluations/probe_sqlite_lock_at_write_time.py` fails checks A, B and C on published 0.37.0 (falsify job
36892).

## EARS

- E1. When `SqliteQueue` claims a message, the queue shall set the message's lock to end `lock_duration` after
  the claim's write runs, however long the claim waited for the database write lock. Threshold: after a 1.5 s
  wait under a 1.0 s `lock_duration`, a poll made straight after the claim returns no message.
- E2. When `SqliteQueue.extend_lock` extends a lock, the queue shall set the lock to end the given duration
  after the extension's write runs. Threshold: as E1.
- E3. If a claim read a message as unlocked and the message's lock is in force when the claim's write runs,
  then the queue shall leave the message to its holder and deliver nothing for it.
- E4. When a lock has expired and nothing extended it, the queue shall deliver the message to the next poll
  with its attempts raised by one.
- E5. When `push_claimed` inserts a leased message, the queue shall set its lock from the time the insert runs.
- E6. The PostgreSQL queue is unchanged. It already uses `NOW()` inside the statement.
- E7. When `TaskLeaseManager.acquire` or `renew` writes a lease, the manager shall set the lease to end one TTL
  after the write runs, read from the database's clock, on SQLite and on PostgreSQL. Threshold: after a 1.5 s
  wait for the lease row under a 1.0 s TTL, another owner's `acquire` made straight after returns False.
- E8. When `TaskLeaseManager.acquire` decides whether an existing lease has ended, the manager shall compare it
  with the database's clock at the time the write runs.
- E9. When a lease has ended and nothing renewed it, the manager shall give it to the next owner that asks.

## Technical problems

1. A lease expiry must be measured from when the lease write takes effect. The client clock is read before the
   statement waits for the write lock (SQLite: up to `busy_timeout`, 30 s by default) or for a row lock
   (PostgreSQL).
2. The SQLite claim is a read followed by a conditional write. The condition is `version`, which `extend_lock`
   does not change, so the write acts on a stale read of `locked_until`.
3. The task lease on PostgreSQL compared times taken from different workers' clocks.

## Solution domains

- Lease-based mutual exclusion: the party that serialises the writes sets the expiry. The PostgreSQL queue
  already does this.
- Optimistic concurrency: the write repeats the predicate that the read decided on.
- SQLite: `'now'` is read once per statement, after the statement has taken the write lock. Checked on SQLite
  3.46.1 with a standalone script: a claim that waited 1.03 s got a lock with 0.29998 s left of 0.300 s, and a
  claim queued behind an extension changed 0 rows.
- PostgreSQL: `clock_timestamp()` is read when the expression is evaluated. In `ON CONFLICT DO UPDATE` the
  `SET` and `WHERE` are evaluated after the conflicting row is locked.
- PostgreSQL: a plain `UPDATE` computes its `SET` values before it waits for the row lock, and it re-evaluates
  them only when the row was changed meanwhile. Pipeline 7632 showed this: `renew` written as one `UPDATE` with
  `clock_timestamp()` still left an expired lease after a 1.5 s wait (py311 job 36931). `renew` therefore locks
  the row with `SELECT ... FOR UPDATE` and then updates it in the same transaction.

## Alternatives

- Expiry from the database clock inside the statement, and the unlocked predicate repeated in the claim's
  `WHERE`. **Chosen**: one statement, no extra round trip.
- `BEGIN IMMEDIATE` before reading the Python clock. Rejected: every idle poll would take the write lock, and
  python `sqlite3` begins transactions differently by `isolation_level`.
- `extend_lock` raises `version`. Rejected on its own: it closes problem 2 and leaves problem 1.
- A longer lock in the heartbeat test. Rejected: the fault stays for any `lock_duration` shorter than the wait.
- `EXCLUDED.expires_at` in the PostgreSQL upsert. Rejected: `EXCLUDED` is computed before the row-lock wait.
- One `UPDATE` with `clock_timestamp()` for `renew` on PostgreSQL. Rejected: measured red on pipeline 7632.

## Call sites checked

`grep -rn "extend_lock(\|poll_one(\|poll_many(\|push_claimed(" src/` and `grep -rn "\.acquire(\|\.renew(" src/`:
the return values and arguments are unchanged. `locked_until` is written as `YYYY-MM-DDTHH:MM:SS.mmm+00:00`,
which every reader compares through `julianday()`. `task_leases.expires_at` stays epoch milliseconds.

## Verification

- `tests/test_sqlite_lock_at_write_time.py` (5 tests) and `tests/test_task_lease_at_write_time.py` (3 tests,
  both backends).
- `audit/evaluations/probe_sqlite_lock_at_write_time.py` checks A to F.
- Red on 0.37.0: `audit/evaluations/expect/0.37.0.tests` and `.probes`. The renew test is new API and is proven
  by a stored mutant diff.

## Not covered

A heartbeat thread that is not scheduled for longer than half the lock duration still lets the lock end. With
the default 60 s lock that is a 30 s stall.
