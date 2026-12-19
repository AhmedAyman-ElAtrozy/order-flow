# Task 38, second attempt (2026-12-14, 19:31-22:57 UTC): floor 1000 MB, old validator, partly refused for memory

These are real records, moved here unchanged except for one scrub (see below) from `docs/perf/raw/capacity-2026-12-14-*` and `docs/perf/raw/capacity-analysis/driver.log`. `scripts/perf/capacity-driver.sh` ran at commit 12cd67b with the floor lowered for Task 38 only (`MIN_FREE_MB=1000`, the usual floor is 2500). The setup was 200 users, login burst 250, and per-user limits at their defaults (burst 30, 5/s). The knee rule was the one in force that night: under 95% of the target rate, non-2xx over 1%, e2e p95 over 2 x the L5 p95, or a growing outbox.

**Old validator.** Invariant I3 still validated envelopes with one `node` process per 100 files. On this machine `node` took 1-21 s to start, so I3 took about 45 min for 16,203 envelopes. That is tooling time after the measured window. It did not change any measured number.

| Run | Result |
|---|---|
| L5 run 1 | **no result: harness crash.** `perf.ps1:189` (the `node scrub-summary.mjs` call) threw the PowerShell error "No process is on the other end of the pipe" (0xE9) from `SetConsoleWindowTitle`. `L05.json` only has the fields written before the run (no `status`, no k6 numbers). The driver printed its missing status as "undefined", and the checker counted only run 2 ("1 measured run(s)") |
| L5 run 2 | ran. e2e p50/p95/p99 321.9 / 487.7 / 534.9 ms, 0 non-2xx, I1-I9 PASS. This p95 was the latency reference |
| L50 run 1 | **completed; invariant validation took about 50 min because of the tooling** (window 19:48:39-19:51:22 UTC, envelopes written 19:54:28, status written 20:40:01). 5401 orders, all final. e2e p50/p95/p99 382.6 / 527.1 / 566.7 ms, 0 non-2xx, 0 dropped iterations. **I1-I9 PASS** (I3: 16,203 envelopes, invalid 0, topic = outbox) |
| L50 run 2 | ran. 5411 orders. e2e p95 526.3 ms, 0 non-2xx, I1-I9 PASS. Minimum free memory 2226 MB (below the usual floor) |
| L100 run 1 | ran, **saturated: the knee at L100.** 10,746 orders. e2e p50/p95/p99 5487 / **19,447.8** / 22,658.6 ms. The orchestrator outbox grew 3.53 rows/s. 0 non-2xx. I1-I9 PASS (32,238 envelopes, invalid 0). Minimum free memory 2160 MB (below the usual floor); 1051 MB free when it ended |
| L100 run 2 | not run: memory (240 MB free on the first try, 678 MB on the retry) |
| L100 run 3 | not run: memory (956 MB free, then 505 MB on the retry) |
| L200, L400 | not run: the climb stopped at the knee |
| Burst run 1 | not run: memory (949 MB free, then 934 MB on the retry) |
| Burst run 2 | ran. 1000 accepted in 11.3 s, all final after 23.54 s. e2e p95 13,024.4 ms. 0 errors, 0 429s. I1-I9 PASS |
| Burst run 3 | ran. 1000 accepted in 6.77 s, all final after 16.98 s. e2e p95 10,280.8 ms. 0 errors, 0 429s. I1-I9 PASS |

**One file was scrubbed before it was committed.** L5 run 1 crashed exactly at the scrub step, so its `L05-k6.json` still held the k6 setup data: the load-test users' access tokens, 400 token-like strings. `scripts/perf/scrub-summary.mjs` was run on it (the same scrub every other summary gets), and nothing else in the file changed. The tokens were short-lived JWTs for synthetic users on a local stack, and they never left the machine.

The rerun that produced the capacity report used the one-process validator and new labels (`capacity-2026-12-19-*`). The first attempt, refused at the 2500 MB floor, is in `../capacity-attempt1-refused-2500/`.
