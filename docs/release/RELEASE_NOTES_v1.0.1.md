# OrderFlow v1.0.1

**A patch release:** CI reliability, a fix for the local `dev.ps1` commands, two flaky tests fixed at their cause, and dependency updates. No feature changes:
- no database migration;
- no change to the event, topic or HTTP contracts;
- no change to `docker-compose.yml` or `.env.example`.

The v1.0.0 notes stay unchanged as the record of that release ([RELEASE_NOTES.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/RELEASE_NOTES.md)).

## Fixes

**D-77: CI failed on Maven Central downloads** (ADR-054 in [docs/decisions.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/decisions.md); investigation in [ci-reliability.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/ci-reliability.md)).
- **Before:** two main runs and three Dependabot runs failed when the Maven wrapper could not download Maven from `repo.maven.apache.org`.
- **Now:**
  - The Inventory image builds with `maven:3.9.16-eclipse-temurin-21`, pinned by digest. The CI integration job copies Maven out of that same image, so CI never downloads Maven itself. `./mvnw` stays for local development.
  - Dependency downloads are retried only when a download failed: 5 tries, waits of up to 60 s. Tries 2, 4 and 5 go through Google's mirror of Maven Central ([mvn-retry.sh](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/services/inventory/.mvn/ci/mvn-retry.sh)).
  - The test suite runs offline afterwards and is never retried, so a flaky test still fails CI.
  - The image layers and the Maven repository are cached between CI runs.
- **The mirror trade-off:** every try runs with strict checksums, so a corrupted download fails. But a checksum proves integrity, not origin: the mirror is a second source that could serve a consistent but different artifact. The exposure is limited:
  - the mirror is used only after Maven Central failed;
  - only in CI and the image build, never locally;
  - for exact versions only.

**D-72 and D-78: two flaky tests, fixed at the cause.**
- **The cause:** `DatabaseOutageTest` and `PermanentFailureTest` count retry attempts. When a consumer joined the group mid-retry, the rebalance gave the record a fresh retry state, and the counter restarted at 1 (`[1, 2, 3, 1]`, `[1, 2, 3, 1, 2, 3, 4, 5]`). That is Kafka semantics, not a product bug.
- **The fix:** both tests now wait for a stable group (three consumers, one partition each) through one helper. The regression test `StableGroupCheckTest` pins the check, including the state the CI log showed: one consumer owning all three partitions.

**D-79 (Major): local `dev.ps1` commands ran without their passwords** ([defects.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/defects.md)).
- **Cause:** since Task 32, so also in v1.0.0, the output of `node init-env.mjs` leaked into PowerShell return values. `Read-DevEnv` returned an array, and every `Set-*Env` read empty values.
- **Who it affected:** only the local `dev.ps1` test and run commands of the four services. For example, `dev.ps1 test-inventory` failed with `password authentication failed`.
- **Not affected:**
  - the README's Docker path (`docker compose up`, `scripts/smoke.mjs`), which does not use `dev.ps1`;
  - CI, which does not use it either.
- **Fix and test:** `Ensure-Env` sends that output to the console. The regression test [dev-env.test.ps1](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/scripts/dev-env.test.ps1) runs in CI.

## New checks

- **Maven consistency (release-check R6):** the Maven version of the wrapper must equal the tag of the pinned Maven image ([maven-consistency.mjs](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/scripts/release/maven-consistency.mjs)). In CI the tag must also resolve to the pinned digest, so a digest from a different image fails. Tests plant a mismatch.
- **Version consistency across releases (release-check R1):** v1.0.1 is the current version everywhere, while the v1.0.0 notes keep naming v1.0.0. Tests plant an inconsistent version.

## Dependency updates

Merged one at a time, with CI green on the PR and on main after each. The decisions are in [dependabot-triage.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/dependabot-triage.md).

| Where | Update | Runtime? |
|---|---|---|
| order-orchestrator image | distroless `static-debian12` base, new digest | yes |
| api-identity, payment-adapter | express 5.2.1 -> 5.3.0 | yes |
| inventory | Spring Boot 4.1.2 -> 4.2.0 | yes |
| order-orchestrator | franz-go 1.22.3 -> 1.22.4, kadm 1.20.0 -> 1.20.1 | yes |
| api-identity | undici 7.30.2 -> 7.30.3 | yes |
| api-identity | ioredis 6.0.0 -> 6.1.1 | yes |
| api-identity | NestJS (core, common, platform-express) 11.2.10 -> 11.2.12, together | yes |
| order-orchestrator | goose 3.30.1 -> 3.30.2 (migrations library) | yes, no new migration |
| api-identity, payment-adapter | eslint 10.15.0 -> 10.16.0, typescript-eslint 8.73.0 -> 8.74.0 | no (lint) |
| api-identity | @types/node 24.19.2 -> 24.19.4 | no (types) |

**Closed, revisit deliberately:**
- the majors of undici 8, @types/node 26, NestJS 12 and TypeScript 7;
- the Maven wrapper 3.10.2 alone;
- a Maven image digest that is not the 3.9.16 tag.

**Dependabot configuration** ([dependabot.yml](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/.github/dependabot.yml)):
- monthly, at most 3 open PRs per ecosystem;
- eslint and NestJS grouped;
- semver-major updates ignored for `@types/node`, `undici`, `@nestjs/*` and `typescript`;
- the `maven` image ignored: it is bumped together with the wrapper, by hand.

## How it was verified

**The runtime updates** (the distroless base image, express in the gateway and the adapter, Spring Boot 4.2.0, franz-go, undici, ioredis, NestJS 11.2.12) **were verified by the CI suites and the stack smoke test.** CI on the released code, main at `fcd9814` ([raw/v1.0.1/ci-main-fcd9814.txt](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/raw/v1.0.1/ci-main-fcd9814.txt)):
- **Go:** 17 Orchestrator packages ok against real Postgres and Kafka.
- **Gateway:** jest 119 passed, 1 skipped, against real Postgres and Redis.
- **Adapter:** 82 of 82.
- **Inventory:** 132 tests, 0 failures.
- **Stack:** the four images built; compose-check 17 PASS, 0 FAIL; the stack smoke 9 of 9 PASS.

**Locally on this release's code** ([raw/v1.0.1/](https://github.com/AhmedAyman-ElAtrozy/order-flow/tree/v1.0.1/docs/release/raw/v1.0.1)):
- **Inventory suite:** 132 tests, 0 failures, with Spring Boot 4.2.0.
- **Gateway and adapter suites:** not run, memory (2304 and 1970 MB free). CI ran them.
- **Local e2e E1-E11:** not rerun, memory (2189 MB free). The last full e2e is v1.0.0's.

**Not run since v1.0.0:** the restart and replay scenarios S2-S8, the same gap as in v1.0.0 ([LIMITATIONS.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/LIMITATIONS.md)). The scorecard ratings are unchanged: 6 Met and 4 Partially met ([scorecard.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.1/docs/release/scorecard.md)).

**Defect register:** 79 items, no open Critical or Major.

## Upgrade from v1.0.0

- **Rebuild the images:** `docker compose build` (or `docker compose up -d --build`). The Inventory image now builds with the pinned Maven image.
- **Nothing else changes:** no migration, no new environment variable, no contract change.
- **Local `dev.ps1` users:** the test and run commands work again; no action needed.
