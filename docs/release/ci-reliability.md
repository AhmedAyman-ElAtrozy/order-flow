# CI reliability: why runs failed, and what changed (after v1.0.0)

Investigated on 2026-12-08, after the v1.0.0 release, from `gh run list` and `gh run view <id> --log-failed`. Every log line below is copied from those logs. The decision is ADR-054 (`docs/decisions.md`); the defects are D-77, D-78 and D-79 (`docs/release/defects.md`).

## 1. stack-smoke: "Build the four images" (main)

| Run | Commit | Failed job, step | First error lines | Cause |
|---|---|---|---|---|
| 47967732419 (Task 34 push) | `ce9daa7` | stack-smoke, Build the four images | `wget: Failed to fetch https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.16/apache-maven-3.9.16-bin.zip` at 0.297 s, 10.46 s and 40.56 s, then `target inventory: failed to solve: process "... ./mvnw -B -ntp -q dependency:resolve ..." did not complete successfully: exit code: 1` | (a) Maven Central download |
| 47976549306 (Task 35 push) | `edc5f67` | stack-smoke, Build the four images | the same three `wget: Failed to fetch` lines (0.336 s, 10.51 s, 40.62 s) and the same `failed to solve` | (a) Maven Central download |
| 48083312810, attempt 1 (PR #51) | `6694d4e` | stack-smoke, Build the four images | not available: GitHub answers HTTP 503 for this job's log (tried twice) | not determinable; the rerun passed |

In both main runs every other download in the job worked (Docker Hub, Ubuntu packages, npm). The Inventory image's wrapper downloaded Maven itself and gave up after 3 tries in about 40 s (D-68's retry, Task 32).

## 2. integration: "Inventory mvnw verify against real Postgres and Kafka"

All ten failed runs of this step that `gh run list --workflow ci.yml --limit 100` shows. The request named four Dependabot runs; there are seven.

| Run | Branch | Commit | First error lines | Class |
|---|---|---|---|---|
| 47973729073 | test/task-35-clean-checkout-demo | `7050b9a` | `DatabaseOutageTest.retriesWithoutCommittingWhileTheDatabaseIsDownThenProcessesEverythingExactlyOnce:111 [attempt counter grows, it never resets]`: actual `[1L, 2L, 3L, 1L]` | (b) flaky test, D-72 |
| 47962494597 | docs/task-33-runbook | `4609db4` | the same assertion at line 98, `[1L, 2L, 3L, 1L]` (the security job also failed: D-73) | (b) flaky test, D-72 |
| 47956857048 | dependabot: payment-adapter eslint 10.16.0 | `d2a16b5` | the same assertion at line 98, `[1L, 2L, 3L, 1L]` | (b) flaky test, D-72 |
| 47956736775 | dependabot: api-identity undici 8.14.0 | `c83c97d` | the same, line 98 | (b) flaky test, D-72 |
| 47956712868 | dependabot: api-identity express 5.3.0 | `6e956f0` | the same, line 98 | (b) flaky test, D-72 |
| 47956626664 | dependabot: spring-boot-starter-parent 4.2.0 | `e1ed2cc` | `PermanentFailureTest.permanentFailureGoesToTheDlqAfterBoundedRetriesAndThePartitionKeepsMoving:102`: actual `[1L, 2L, 3L, 1L, 2L, 3L, 4L, 5L]`, expected `[1L, 2L, 3L, 4L, 5L]` | (b) flaky test, **new: D-78** |
| 47956847147 | dependabot: payment-adapter express 5.3.0 | `7918879` | `wget: Failed to fetch https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.16/apache-maven-3.9.16-bin.zip` | (a) Maven Central download |
| 47956723161 | dependabot: api-identity @types/node 26.6.11 | `ae781e4` | the same `wget: Failed to fetch` (3.9.16) | (a) Maven Central download |
| 47956655007 | dependabot: apache-maven 3.10.2 | `f8dfa63` | `wget: Failed to fetch https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.10.2/apache-maven-3.10.2-bin.zip` (3.10.2 exists: HTTP 200 on 2026-12-08) | (a) Maven Central download |
| 47949898397 | chore/task-32-ci-hardening | `120ab80` | `./mvnw: Permission denied`, exit code 126 | (c) D-67, fixed in Task 32 |

### Findings

- **(a) Maven Central download, 3 runs here and 2 on main.** The integration step ran `./mvnw` once with no retry, so one refused download failed the job. All seven Dependabot runs started within two minutes (00:45:33Z to 00:47:05Z). The logs do not say why the downloads failed (wget prints no status), so a rate limit is possible but not proven.
- **(b) Flaky test D-72, 5 runs: is it the consumer-group rebalance one from Task 35? Yes.**
  - All five ran test code from before Task 35's fix (stable-group wait, `edc5f67`). 47973729073 is the run whose log gave the Task 35 diagnosis.
  - The Dependabot branches are based on Task 32's `4aab7ad`, so their runs still use the old test.
  - **No run with the fix has failed it.** The integration job passed in all 6 `ci` runs that finished after it: 47974929172 (Task 35 PR), 47976549306 (main), 47977568668, 47978339226 and 48083312810 (PR #51), and 48116611632 (main). One more, 48083260351, was cancelled.
- **(b) Flaky test D-78, 1 run: the same cause in another test.**
  - `PermanentFailureTest` counts the poison record's attempts too, but it never got the stable-group wait. Its log shows the rebalance mid-retry (`docs/release/raw/ci-reliability/permanent-failure-rebalance-47956626664.txt`):
    - one consumer got all three partitions at 00:49:32.884Z;
    - all three were revoked at 00:49:36.412Z and reassigned one per consumer;
    - the counter restarted: `[1, 2, 3, 1, 2, 3, 4, 5]`.
  - That is Kafka semantics, not a product bug: a reassigned partition starts a fresh retry state. It can still fail on main today (v1.0.0), because the test does not wait.
- **(c) Something else, 1 run:** D-67 (`mvnw` not executable in git), fixed in Task 32 before that branch merged.

## 3. What changed (this PR)

- **(a)** ADR-054: no Maven download in CI or the image build (pinned `maven:3.9.16-eclipse-temurin-21` image), downloads retried only on a download failure (5 tries, waits up to 60 s) with Google's mirror of Maven Central as the fallback, strict checksums, and caches for the image layers and `~/.m2/repository`. The real Inventory suite runs offline and is never retried.
- **(b)** The stable-group wait is now one helper, `KafkaTestSupport.awaitStableGroup`. `DatabaseOutageTest` and `PermanentFailureTest` both call it. The regression test `StableGroupCheckTest` pins the stability check, including the exact state from the CI logs: one consumer owning all three partitions.
- **Found while verifying, D-79 (present in v1.0.0):**
  - **Symptom:** `.\scripts\dev.ps1 test-inventory` failed locally with 82 errors, `password authentication failed for user "inventory_svc"`.
  - **Cause:** since Task 32, `Ensure-Env`'s `node init-env.mjs` output leaked into the return value of `Read-DevEnv`. It returned `@(<line>, <hashtable>)`, so every `Set-*Env` in `dev.ps1` read empty values. This breaks the local test and run commands for all four services; CI is not affected (it does not use `dev.ps1`).
  - **Fix:** `Ensure-Env` sends that output to the host.
  - **Regression test:** `scripts/dev-env.test.ps1`, in the CI docs job. It fails 4 of 4 checks before the fix and passes 4 of 4 after (`docs/release/raw/ci-reliability/dev-env-test-*.txt`).

## 4. Verification (raw files in `docs/release/raw/ci-reliability/`)

| What | Result | Raw file |
|---|---|---|
| Inventory image built with Maven Central blocked (`--add-host repo.maven.apache.org:127.0.0.1`), no cache | try 1 failed with a download error, try 2 through the mirror, `BUILD SUCCESS`, image built | `inventory-build-central-blocked.txt` |
| The integration job's Maven flow (the pinned image's Maven 3.9.16), Central blocked, empty repository, non-root | dependency step: try 2 through the mirror passed; the offline run with plain settings passed; a compile error was not retried | `integration-flow-central-blocked.txt` |
| `dev.ps1 test-inventory` against the dev infra | 132 tests, 0 failures, 0 errors | `test-inventory.txt` |
| `DatabaseOutageTest`, `PermanentFailureTest`, `StableGroupCheckTest`, 3 runs | 3 of 3 passed (7 tests each) | `retry-tests-3-runs.txt` |
| Clean clone (own compose project, dev volumes untouched): `docker compose build --no-cache` of the four images | exit 0; the Inventory build ran through `mvn-retry.sh`, and try 1 (Maven Central) passed | `clean-clone/build.txt`, `clean-clone/steps.log` |
| compose-check on that build (all rules, including the secret scan) | 17 PASS, 0 FAIL: only the gateway publishes a port (127.0.0.1:3000), no metrics port, the test API off, every app image non-root (inventory `10001:10001`) | `clean-clone/compose-check.txt` |
| `up --wait` and `scripts/smoke.mjs` | every service healthy; SMOKE PASS, 9 passed, 0 failed. The first try stopped at the memory floor (1301 MB free after the build); the second ran at 3571 MB | `clean-clone/smoke.txt`, `clean-clone/compose-ps.txt`, `clean-clone/steps.log` |
| First clean-clone attempt | `docker compose build` failed on Docker Hub, not Maven: `failed to do request: Head "https://registry-1.docker.io/v2/docker/dockerfile/manifests/1": EOF` (payment-adapter); kept as raw | `clean-clone-attempt1/` |

The central-blocked image build ran before the mirror's id was changed to `central`. With the old id, the second build step downloaded again through the retry; that is why the mirror now uses the `central` id (ADR-054).

## 5. Not determinable

- **The reason Maven Central refused or dropped the downloads:** wget prints no status, and the runners' network is not ours to inspect.
- **PR #51's first stack-smoke attempt:** GitHub still refuses its log (HTTP 503).
