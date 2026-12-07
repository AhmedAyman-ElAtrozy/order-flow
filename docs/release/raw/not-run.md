- **Scenarios S2, S3, S3b, S4, S5, S6, S7, S8: not run, memory.** Each was refused below the 2.5 GB floor on three separate attempts, each with its retry:
  - after the race-detector container, at about 2.1-2.2 GB;
  - later, at about 1.7-1.9 GB, while another application on the machine held memory.

  They were refused before starting, never started and then failed (`steps/scenario-S*.json`, consoles `regression-console*.txt` are not committed; the step records are). S1 ran and passed. The same S1-S8 restart and replay properties were last shown passing in Week 3 (`docs/reviews/week-3.md`). The Week 5 faults F1-F7 cover kills and broker and database restarts with payments on, and passed in this run.
- **Harness defects found in this regression** are in `docs/release/defects.md` (D-62 to D-66). Their first-run outputs are kept in `raw/first-run/`:
  - security A1 transport race (`first-run/security-A1-transport-race.txt`);
  - the go-race false PASS (`first-run/go-race-false-pass.txt`);
  - the self-test FAIL on a missing sample (`first-run/selftest-S1-A7A4-checker-bug.txt`, `first-run/fault-selftests/`);
  - an interrupted self-test whose data was restored (`first-run/selftest-interrupted-restore.md`);
  - an I3 failure after restore on F2 while the Go suites were running at the same time on the shared database (`first-run/selftest-F2-I3-transient.txt`). Run alone it passed (`invariants/fault-F2-SKU-F2R31-4564.txt`).
- **The fault self-tests** were rerun after the checker fix (D-65). The verdicts in the self-test table are read from those raw outputs.
