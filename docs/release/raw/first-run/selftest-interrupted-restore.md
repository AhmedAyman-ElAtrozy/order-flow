# Interrupted self-test, data restored (Task 31)

When the first regression runner was stopped (the scenario step hung, defect D-63), its invariant
self-test for prefix `SKU-S1R1-C73D-` was killed between tamper step 6 ("put the attempt of a
CONFIRMED order back to INITIATING") and that step's restore. The run then failed I6 and I8 on that
prefix only.

Found with SQL: exactly one attempt of the prefix was INITIATING (attempt
`34f0b14a-70fa-4616-8784-f90374b0cc13`, order CONFIRMED); the other 27 attempts were CONFIRMED; no
charge was missing. The attempt was set back to CONFIRMED, which is what the self-test's own
`finally` does. The self-test was then rerun on that prefix (see `invariants/`).

## Second occurrence (found by the Task 33 restore drill)

A manual self-test on prefix `SKU-E2E-BFB4-` was run during Task 31 under a 300 s `timeout`. The timeout killed it inside the same step-6 window. The Task 33 drill's "invariants before" check then failed I6 and I8 on that prefix (kept as found: `first-run/drill-invariants-before-E2E-found-I6-I8.txt`, UTF-16).

One attempt was INITIATING on a CONFIRMED order (`bb7aa09c-4f7f-4807-b44e-2377a840fa9d`). It was set back to CONFIRMED, as the self-test's `finally` would have done, and the drill was rerun from the start.

**Lesson:** never put an external timeout on `check-invariants.ps1 -SelfTest`. It tampers and restores in a `finally` block, and a kill skips that block.
