# Task 38, first attempt (2026-12-14, 18:53-19:26 UTC): every level refused at the 2500 MB floor

These are real records, kept as they were written. `scripts/perf/capacity-driver.sh capacity-2026-12-14 200 250` ran with the usual 2.5 GB floor (`perf.ps1 -MinFreeMB 2500`). The setup was 200 users, login burst 250, and per-user limits at their defaults. The run order was L5, L50, L100, L200 and then L400, two runs each, each refused run retried once.

- Before each try the WSL page cache was dropped; free memory was then 2709-4416 MB.
- Every try started its services and k6, and the memory watchdog (`scripts/perf/sampler.ps1`) stopped k6 on its first sample, between 1602 and 2497 MB free. No level produced a k6 summary, so there are no numbers.
- Every level is **"not run: memory (X MB free)"**: L5, L50, L100 and L200, runs 1 and 2, both tries each. `run1/` and `run2/` keep the retry's level JSON, samples and queues (a retry overwrites the first try's files). `driver.log` has both tries of every level, with the free memory before and after.
- After L200 the driver logged a Git Bash `fork: Resource temporarily unavailable` error, and the owner then stopped the attempt. **L400 run 1 had started anyway and was interrupted** (see the correction below); the burst never started.
- After the interrupted L400 run was stopped, no service, k6 or sampler process was left running.

The owner then lowered the floor for Task 38 only (`-MinFreeMB 1000`); the runs that produced the capacity report are in `docs/perf/raw/capacity-2026-12-14-*`.

**Correction, added the same evening:** stopping the driver task at 19:26 ended only its outer shell, and its child processes went on to start **L400 run 1 at 19:27:43**. That run was stopped by hand at about 19:30, together with k6, both samplers and the four services, so nothing was left running. Its partial files are in `run1-L400-interrupted/`: `env.json`, `run-config.json`, 5 memory samples (19:29:34-19:29:50, 3255 down to 2871 MB free, no abort) and 1 queue sample. There is no k6 summary and no level JSON. It is **not a result**: it was interrupted, not refused and not measured.
