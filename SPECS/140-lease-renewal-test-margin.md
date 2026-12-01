# 140: a lease renewal test failed once on main

Ticket: issuedb #140. No release: nothing here changes how the engine behaves. Found on main pipeline 7663, the
0.38.0 tree, after 0.38.0 was published.

## Observed

- Job py311 (37160) of pipeline 7663 failed
  `tests/test_task_lease_renewal.py::test_a_held_lease_stays_held_past_its_ttl_until_it_is_released[postgres]`:
  a second owner took a lease 2.6 s after it was acquired with a 1 s TTL. 1 failed of 3421.
- The tests job (Python 3.14) of the same pipeline passed it. So did 15 other PostgreSQL runs on fixed code
  (pipelines 7609, 7616, 7632, 7645, 7649, 7654 and 7664, both jobs).
- The failure report holds no renewal warning and no lost-lease error. No renewal raised, and none returned
  False before the assertion.
- Each xdist worker has its own database, and no test deletes from `task_leases`.
- Pipelines 7663 and 7664 ran on the CI host at the same time.
- What delayed the renewal was not measured. E4 measures it.

## EARS

- E1. When a lease test or probe holds a lease past its TTL, the test shall use a TTL of at least 2 s and leave
  at least 2 s between one missed renewal and the loss of the lease. Threshold: TTL 3 s held for 4 s in
  `tests/test_task_lease_renewal.py` and `probe_task_lease_renewal.py`; TTL 2 s after a 2.5 s wait in
  `tests/test_task_lease_at_write_time.py`.
- E2. If another owner takes the lease in `tests/test_task_lease_renewal.py`, then the failing assertion shall
  name each renewal the holder made: when it started, how long it took and whether it kept the lease.
- E3. The fleet job shall run a probe on SQLite and PostgreSQL in which a second owner asks for a held 3 s lease
  every 50 ms for 15 s and is refused each time, and is given it within the TTL plus 2 s once the holder stops
  renewing.
- E4. The same probe shall hold a 1 s lease under the same contention for 60 s and print whether it was lost,
  the longest time between the starts of two renewals and the slowest renewal. This part is printed and not
  judged.
- E5. `docs/guide/resilience.rst` and the module docstring of `persistence/task_lease.py` shall state that a
  worker which cannot extend a lease for two thirds of the TTL can lose it, and what it logs when another
  worker has taken it.

## Technical problems

1. A timing test whose margin (0.67 s) is smaller than a pause the CI host can produce reports a fault the
   engine does not promise to prevent.
2. A failure of that test names no cause.
3. The guide stated the guarantee without its limit ("whatever the TTL").

## Solution domains

- A lease with a TTL and periodic renewal. The holder keeps the lease only while renewals land within one TTL
  of each other. Renewal every third of the TTL tolerates a pause of two thirds of it.
- Measurement in the harness, as the bench timings are: printed in the fleet job and not gated.

## Alternatives

- Test margin. TTL 3 s held for 4 s. **Chosen**: a missed window needs a 2 s pause, for 4 s per test.
  Rejected: keep 1 s and run the test again when it fails, because a second run hides a real loss as well as a
  pause. Rejected: a fake clock, because the database's clock times a lease since #138 and a fake clock would
  test a model of it.
- Cause. A probe that measures renewals on CI's PostgreSQL while a second owner contends. **Chosen**.
  Rejected: naming CI load as the cause from the log alone, because the log does not show it.
- A warning in the engine when a renewal lands late. Not done here: it changes the wheel, and no release is cut
  for it.

## Not changed

The queue lock tests (`tests/test_sqlite_lock_at_write_time.py`, `tests/test_lock_heartbeat_margin.py`) keep
their timings. They passed in each of the 16 runs listed above.

## Measured

`probe_task_lease_under_contention` in the fleet job, a 1 s lease held for 60 s while a second owner asked every
50 ms:

| Pipeline | Backend | Lost | Renewals | Longest gap between renewals | Slowest renewal |
|---|---|---|---|---|---|
| 7700 | SQLite | no | 178 | 0.34 s | 0.01 s |
| 7700 | PostgreSQL | no | 178 | 0.37 s | 0.04 s |
| 7704 | SQLite | no | 173 | 0.36 s | 0.03 s |
| 7704 | PostgreSQL | no | 174 | 0.35 s | 0.02 s |
| 7723 | SQLite | no | 176 | 0.78 s | 0.45 s |
| 7723 | PostgreSQL | no | 177 | 0.45 s | 0.12 s |

A 1 s lease is lost when no renewal lands within 1 s of the one before. With renewals a third of a second apart
that takes a pause of about 0.67 s. On pipeline 7723 two renewals on SQLite started 0.78 s apart and one took
0.45 s, and the lease was kept. The CI host therefore produces pauses of the size that loses a 1 s lease. That
fits the failure on 7663 and does not prove its cause, which was on PostgreSQL and was not measured. The 3 s
lease of the tests tolerates a 2 s pause. The probe prints these figures on each pipeline.

The tests job took between 14.0 and 26.1 minutes over pipelines 7609 to 7704 and was stopped at 32. Its limit
and that of the Python 3.11 job are 40 minutes now.
