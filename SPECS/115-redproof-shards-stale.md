# 115: Red-proof shards on CI: 1187 of 3068 tests proven, the stored proof list is five releases old

Ticket: #115. Opened 2026-11-24 from CI pipeline 6319.

EARS SPEC:
- The four red-proof shard jobs shall exit 0 on main: each collected test is proven red on at least one engine mutant or is listed in audit/redproof/unproven_allowed.txt with a reason.
- When a release adds or changes tests, the change shall update audit/redproof/known_proofs.tsv in the same pull request, from a CI rebaseline run.
- Each shard shall finish within its 130-minute timeout with no test left at 0 mutants tried.

Found 2026-11-24 in CI pipeline 6319 on main 571ea1c, the first run in which the shards got past the cluster guard and ran to the end:
- shard 1 (job 28900): proven 240 of 627, violations 431, replay 368 known proofs of which 75 mutants still apply.
- shard 2 (job 28901): proven 330 of 1095, violations 804, replay 882 known proofs, 100 still apply. 558 tests had 0 mutants tried.
- shard 3 (job 28902): proven 273 of 577, allowlisted 5, violations 337, replay 450 known proofs, 88 still apply.
- shard 4 (job 28903): proven 344 of 769, allowlisted 6, violations 448, replay 558 known proofs, 143 still apply.
Total 1187 of 3068 proven, 2020 violations. Each shard ran 80 to 105 minutes.

audit/redproof/known_proofs.tsv (2262 lines) was last changed in a522583 at 0.34.0. Releases 0.34.1 to 0.34.6 moved source without a rebaseline, so most stored mutants no longer apply and the fallback search runs out of time. The tests added under #111 are not in the list: in shard 2, 36 tests of tests/test_event_transaction_order.py and tests/test_event_contract.py were tried against 1 or 2 mutants and none was proven. Each of the 54 new tests is shown red on published 0.34.5 by the falsification job (28895), which is a different proof from a mutant of the current engine.

Synthesis: solution domain mutation testing; concepts a stored proof per test (known_proofs.tsv), replayed first, with a fallback search (audit/redproof/run.py, replay.py, rebaseline.py). No new component. Alternatives: run rebaseline.py in a CI job with a longer budget and commit its artefact, then fix what stays unproven [CHOSEN]; raise the shard timeout and keep searching from scratch each run [REJECTED: 105 minutes already proves 39 percent]; allowlist the unproven tests [REJECTED: 2020 entries would empty the gate]; rebaseline locally [REJECTED: test runs are barred on vm-1].

Related: #112 (manual red-proofs). Not a gate on the 0.34.6 wheel, which the product jobs cover.

## Why most tests had 0 mutants tried (found 2026-12-01, pipeline 7704)

The four shards of pipeline 7704 proved 1047 tests through the search (54 new, 3 known ones not confirmed) and
left 2280 violations. 2123 of the 2399 unproven tests had 0 mutants tried. About 120 tests had 60 or more.

- The narrow search chose the least-tried unproven test as its target and counted a try only when the batch held
  50 tests or fewer (`SPECIFIC_BATCH`). The batch cap was 400, then 60 from 8719885. A batch at the cap counted
  no try, so the target stayed on the first test by name for the whole budget.
- With more tests on the mutant than the cap, the batch was a random sample that could leave the target out.
- The search made 768 picks and ran about 44,500 tests against them. 20 picks proved a test.
- The fallback spent 1309 of its 1582 runs on string constants, many of them `__all__` entries, for 6 proofs.

Changed in `audit/redproof/search.py` (the search state, moved out of `run.py`):

- A narrow pick counts a try for its target when it is made, and the target is in its own batch.
- The batch takes the target's parametrized siblings first, then tests of the same file, then the rest.
- Among the untried mutants on the target's lines the search takes the one the fewest tests execute, and takes a
  string or integer constant only when nothing else is left.
- A target with no untried mutant on its lines is passed over and the next target is tried in the same pick.
- The fallback skips string constants inside an `__all__` assignment.

Alternatives. Give each target a turn in the existing search. **Chosen**. Rejected: raise the budget again,
because 54 proofs for four shards of 90 minutes puts 2280 tests about 40 passes away. Rejected: allowlist the
rest, for the reason given above.

Not measured yet: how many proofs a pass yields with this search.

## First pass with the corrected search (pipeline 7723, 2026-12-01)

The four shards proved 1211 tests through the search: 164 new, and 3 known proofs were not confirmed for the
second pass in a row and are removed from the list. Violations went from 2280 to 2141. Each shard took 97 to
105 minutes of 130.

- 478 picks, of which 31 proved a test. 1644 of 2239 unproven tests still had 0 mutants tried, because a pick
  took 18 to 53 seconds.
- The picks landed on fixture code: `persistence/connection.py`, `queue/sqlite/schema.py`, and the `clear`
  functions of the queues that fixtures call in teardown. The coverage map joins the setup, call and teardown
  contexts of a test, so the line the fewest tests execute is often one that only a fixture reaches.

Changed: the baseline also writes `coverage_call.json`, the tests that executed each line in their call phase
(pytest-cov's `|run` context). A narrow pick takes the mutant on the target's call-phase lines that the fewest
tests execute in their call phase, and runs it against those tests. It uses the all-phase map only for a target
with no untried mutant on a call-phase line. The baseline stops with an error when no line is recorded under a
call phase.

Not measured yet: the yield of a pass with the call-phase map.

## The call-phase map did not work (pipeline 7748, reverted)

pytest-cov recorded almost no engine line under a test's `|run` context: 2 of 1478 and 2 of 1060 lines in
shards 1 and 2, and 0 in shards 3 and 4, which stopped at the baseline's guard after 10 and 12 minutes. The
coveragerc sets `dynamic_context = test_function` beside pytest-cov's `--cov-context=test`, and I have not found
out which of the two writes the contexts the map reads. The change is reverted to the search of 247f63c.
Shards 1 and 2 ran that search in effect and added 63 proofs, so the list holds 1274 rows.

Open: the hit rate of a narrow pick (31 of 478 on pipeline 7723) and the 1644 tests with no mutant tried.

