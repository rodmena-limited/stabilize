# 130: manual proofs job, a proof aborted on its mutant and the job timed out

Ticket: #130 (issuedb). Status: open. Found on pipeline 6763 (main at 8bcfcbb), 2026-11-27.

## EARS spec

- E1. If a manual proof's pytest run exits with a status other than 0 or 1, then audit/redproof/manual_proofs.py shall print the last 30 lines of that run's output with the proof's result line.
- E2. When a client closes its connection before a test HTTP server has answered, the server in tests/http_task/test_http_failures.py shall write nothing to stderr.
- E3. When tests/http_task/test_http_failures.py::test_a_timeout_is_still_tried_again is run alone 50 times on the clean tree and 50 times on its mutant, pytest shall exit 0 every time on the clean tree and 1 every time on the mutant.
- E4. The manual-proofs CI job shall finish its 141 proofs inside its timeout with at least 25% of the timeout unused on a loaded runner. Measured: 51 min on pipeline 6694, 116 of 141 proofs in 62 min on pipeline 6763, against a 60 min timeout.

## Observed (pipeline 6763, main at 8bcfcbb, job 32646, 2026-11-27)

- The job was killed at its 60 min timeout (state timed_out, exit 143) after 116 of 141 proofs. Job 32100 on pipeline 6694 ran the same 141 proofs in 51 min on the same tree apart from docs and .issue.db.
- One proof that passed on 6694 failed: test_a_timeout_is_still_tried_again, "mutant did not fail in the call phase (pytest exit -6)". The only output the harness kept is the last line, "Extension modules: psutil._psutil_linux, ... (total: 7)". That line ends CPython's fatal-error dump, and -6 is SIGABRT.
- The other 6 failures among the 116 are stale diffs already on #112. The 4 remaining #112 failures are among the 25 proofs not reached.

## Cause (my reading, not reproduced; vm-1 runs no tests)

The /slow route sleeps 1.0 s and the client gives up after 0.2 s. On the mutant the test fails about 0.65 s in and pytest, which runs this one test, starts to exit. At 1.0 s the handler thread, a daemon thread, writes to a closed socket, and socketserver.handle_error prints a traceback to stderr. A daemon thread writing to stderr while the interpreter finalises ends in "Fatal Python error: _enter_buffered_busy", which aborts the process. E1 exists to confirm or refute this from the next occurrence.
The same window exists on the clean tree: three handlers wake between 1.0 and 1.4 s and the single-test run exits at about 1.2 s.

## Synthesis

test-fixture hygiene (stdlib socketserver). Concept: a handler thread that outlives its test must not touch process-wide streams. Chosen: override handle_error on the test server to drop ConnectionError and re-raise the rest through the base class. Rejected: daemon_threads = False with block_on_close, because every test using /slow would then wait 1 s at teardown; rejected: shortening the sleep, because the test needs a server slower than the client timeout.

## Scope

tests and audit harness only. No engine code. Goes on the next release's branch; no pull request of its own.

## Verification of E2

`tests/http_task/test_http_failures.py::test_the_test_server_writes_nothing_to_stderr_when_a_client_hangs_up`
resets a connection to `/slow` on the stock `ThreadingHTTPServer` and on `CountingServer`. The stock server must
print a connection error and `CountingServer` must print nothing. Its stored mutant removes the `ConnectionError`
branch of `CountingServer.handle_error`.
