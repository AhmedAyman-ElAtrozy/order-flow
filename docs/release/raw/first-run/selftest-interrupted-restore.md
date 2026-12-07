# Interrupted self-test, data restored (Task 31)

When the first regression runner was stopped (the scenario step hung, defect D-63), its invariant
self-test for prefix `SKU-S1R1-C73D-` was killed between tamper step 6 ("put the attempt of a
CONFIRMED order back to INITIATING") and that step's restore. The run then failed I6 and I8 on that
prefix only.

Found with SQL: exactly one attempt of the prefix was INITIATING (attempt
`34f0b14a-70fa-4616-8784-f90374b0cc13`, order CONFIRMED); the other 27 attempts were CONFIRMED; no
charge was missing. The attempt was set back to CONFIRMED, which is what the self-test's own
`finally` does. The self-test was then rerun on that prefix (see `invariants/`).
