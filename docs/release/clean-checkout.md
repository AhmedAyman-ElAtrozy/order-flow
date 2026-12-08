# Clean-checkout test (Task 35)

## Method

- **The harness:** [scripts/release/clean-checkout.sh](../../scripts/release/clean-checkout.sh) makes an empty temp folder outside the repository, clones the branch from GitHub, and runs **only the README's commands** ([README, "Run it (Docker)"](../../README.md#run-it-docker)) in order. It records each step's exit code, duration, and free memory before and after.
- **The commands:**
  1. `git clone`;
  2. `node scripts/init-env.mjs`;
  3. `docker compose up -d --wait --wait-timeout 300`;
  4. `node scripts/smoke.mjs`;
  5. `.\scripts\demo-interview.ps1 -NoPause`;
  6. `docker compose down`.
- **Harness-only isolation, not a README step:** `COMPOSE_PROJECT_NAME=ofcheckout`, so the run gets its own volumes, as on a machine that never ran OrderFlow. The dev stack was down; it shares the `orderflow-net` network and port 3000.
- **Machine:** this laptop (AMD Ryzen 7 5800H, 16 GB; `docs/perf/raw/baseline/env.json`), Windows 11, Docker Desktop.

## Run 1: FAIL, one undocumented dependency (`raw/clean-checkout/run1/`)

| Step | Exit | Time, s | Free MB before / after |
|---|---|---|---|
| `git clone` | 0 | 4 | 3481 / 3686 |
| `node scripts/init-env.mjs` | 0 | 3 | 3715 / 3671 |
| `docker compose up -d --wait --wait-timeout 300` | 0 | 80 | 3678 / 2589 |
| `node scripts/smoke.mjs` | 0 | 3 | 2581 / 2520 |
| `.\scripts\demo-interview.ps1 -NoPause` | **1** | 161 | 2523 / 2333 |
| `docker compose down` | 0 | 16 | 2376 / 2706 |

**Finding:** the demo's scene 6 runs the invariants, and I3 failed with `invalid=1`.
- **Cause:** the envelope validator needs `scripts/node_modules` (ajv, pinned by `scripts/package-lock.json`), which a fresh clone does not have. The README never said to install it.
- **The checker hid the cause:** it counted the validator's own failure as one invalid envelope.

**Fix**, a product-script fix, not a doc change:
- `scripts/lib/invariants.ps1` installs the pinned validator dependencies (`npm ci` in `scripts/`) when they are missing, as `dev.ps1 contracts` always did.
- If the validator still cannot run, the I3 line now names a `validatorError` instead of a phantom invalid envelope.

Commit: "fix(scripts): invariants install the pinned validator dependencies when missing...".

## Run 2: PASS, zero undocumented steps (the evidence, `raw/clean-checkout/run2/`)

A new clone of the fixed branch (commit `7cc26df`):

| Step | Exit | Time, s | Free MB before / after |
|---|---|---|---|
| `git clone` | 0 | 4 | 3884 / 3862 |
| `node scripts/init-env.mjs` | 0 | 2 | 3885 / 3883 |
| `docker compose up -d --wait --wait-timeout 300` | 0 | 38 | 3879 / 2686 |
| `node scripts/smoke.mjs` | 0 | 4 | 2691 / 2587 |
| `.\scripts\demo-interview.ps1 -NoPause` | 0 | 164 | 2588 / 2287 |
| `docker compose down` | 0 | 17 | 2330 / 2677 |

- **Smoke:** `SMOKE: PASS (9 passed, 0 failed)` (`run2/smoke.json`).
- **Demo:** `DEMO: PASS (27 checks passed, 0 failed)` (`run2/demo-results.json`), including I1-I9 over every demo order. **I3 passed in a clone without `scripts/node_modules`,** which is the regression check for the run-1 fix.
- **About the timings:** `up` took 38 s (80 s in run 1) because this machine's Docker layer cache already held the images from earlier builds. A **cold** first build took 175 s in the Task 32 clean clone (`docs/release/raw/compose/clean-clone.log`).
- **Memory:** the demo started at 2588 MB free, just above the 2.5 GB floor. That is reported here; the demo script itself does not enforce the floor.

## Documentation gaps found

| Run | Gap | Fixed by |
|---|---|---|
| 1 | The invariant checker needed `scripts/node_modules`, which the README does not install | The checker installs the pinned dependencies itself (no new README step) |
| 2 | none | |
