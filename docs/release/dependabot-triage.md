# Dependabot triage (after v1.0.0)

Written on 2026-12-08, **before** acting on any pull request. Main was green: run 48142348096 on `e8d7d5b`. A default decision changes only if a test proves a problem.

**How each PR is handled, one at a time:**
1. Rebase (`@dependabot rebase` or `gh pr update-branch`), then wait for CI on the new head.
2. Check the relevant suites.
3. Squash-merge, delete the branch, pull main.
4. Confirm the CI run on main is green **before** the next PR. If main goes red after a merge: stop, revert that merge with a PR, report.
5. A CI failure for a non-code reason (network) gets one rerun; a second failure counts as real.

Runtime: Node 24 (`.nvmrc` 24.12.0), JDK 21, Go 1.26.11.

## Decisions

| PR | Package (where) | Old -> new | Kind | Decision | Reason |
|---|---|---|---|---|---|
| #37 | `distroless/static-debian12` base image (order-orchestrator Dockerfile) | digest `afa5c87` -> `d75cdd7` | digest (same tag) | **MERGE** | A rebuilt distroless base: OS-level fixes, same tag. **It is a runtime change**: the Orchestrator's final image. Checked by stack-smoke (image build, compose-check, smoke). |
| #39 | `github.com/pressly/goose/v3` (order-orchestrator) | 3.30.1 -> 3.30.2 | patch | **MERGE** | Migration library, patch release; the Go unit and integration suites run the migrations. |
| #40 | `eslint` (api-identity, dev) | 10.15.0 -> 10.16.0 | minor | **MERGE** | Lint only, never shipped (dev dependency); the lint-unit job runs it. |
| #42 | `typescript-eslint` (api-identity, dev) | 8.73.0 -> 8.74.0 | minor | **MERGE** | Lint only (dev dependency). |
| #47 | `eslint` (payment-adapter, dev) | 10.15.0 -> 10.16.0 | minor | **MERGE** | Lint only (dev dependency). |
| #43 | `express` (api-identity) | 5.2.1 -> 5.3.0 | minor | **MERGE, on its own, with the suites** | **Runtime:** the gateway's HTTP framework. Gateway jest (unit and against real Postgres and Redis), stack-smoke through the gateway. |
| #46 | `express` (payment-adapter) | 5.2.1 -> 5.3.0 | minor | **MERGE, on its own, with the suites** | **Runtime:** the adapter's HTTP framework, including the raw-body callback path. Adapter tests against real Postgres, stack-smoke. |
| #38 | `spring-boot-starter-parent` (inventory) | 4.1.2 -> 4.2.0 | minor (framework BOM) | **TRY ON ITS OWN** | **Runtime:** it moves every Spring, Kafka client and JDBC version in the BOM. Merge only if all of these pass: the full Inventory suite, the e2e that can run here, `scripts/smoke.mjs`, and a clean-clone `docker compose build`. Otherwise close it with the reason. |
| #45 | `undici` (api-identity) | 7.30.2 -> 8.14.0 | **major** | **TRY ON ITS OWN** | **Runtime:** the gateway's HTTP client to the Orchestrator (`OrderServiceClient`, 3 s timeout). Check where it is used and its breaking changes, then the gateway suite, the e2e and smoke. Merge only if all of them pass. Otherwise close it with the reason. |
| #41 | `org.apache.maven:apache-maven` (inventory wrapper) | 3.9.16 -> 3.10.2 | minor | **CLOSE ("revisit later")** | ADR-054: the wrapper and the pinned Maven image (`maven:3.9.16-eclipse-temurin-21`) must move together. This PR bumps only the wrapper. |
| #44 | `@types/node` (api-identity, dev) | 24.19.2 -> 26.6.11 | **major** | **CLOSE ("revisit later")** | The runtime is Node 24. The types must match the runtime major, or the compiler accepts APIs that Node 24 does not have. |

## Dependabot configuration (separate PR, merged last)

- **Ignore semver-major updates of `@types/node`** in `services/api-identity` and `services/payment-adapter`: the major follows the runtime (`.nvmrc`), and it moves when the runtime moves.
- **Ignore semver-major updates of `undici`** (added on 2026-12-09 with the #45 decision): a major changes the gateway client's defaults, so it is a deliberate change, not a weekly bump.
- **Group `eslint` and `typescript-eslint`** (and `@eslint/*`) into one PR per directory: they are released and tested together.

## Results

Filled in after each PR, in the order acted on.

| PR | Decision | Result | CI run |
|---|---|---|---|
| #37 | MERGE | merged as 988e7a1; PR CI green (rebased head 21fb8c4); main CI green | PR [48152472310](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48152472310); main [48153543021](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48153543021) |
| #39 | MERGE | merged as e656ed0; PR CI green (head f908c15); main CI green | PR [48154565885](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48154565885); main [48155743111](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48155743111) |
| #40 | MERGE | merged as 675d1cf; PR CI green (head b268532); main CI green | PR [48157015260](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48157015260); main [48158034750](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48158034750) |
| #42 | MERGE | merged as 2a0405c; PR CI green (head bb02ff3, Dependabot's own rebase onto 675d1cf); main CI green | PR [48158504922](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48158504922); main [48160613627](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48160613627) |
| #47 | MERGE | merged as d10dbd1; PR CI green (head 79f57d6, on 2a0405c); main CI green | PR [48161060491](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48161060491); main [48163131460](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48163131460) |
| #43 | MERGE | merged as cad87a6; PR CI green (head 421c93e): gateway jest 119 passed/1 skipped (same as main), compose-check 17/0, smoke 9/9; main CI green | PR [48164296867](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48164296867); main [48165870191](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48165870191) |
| #46 | MERGE | merged as 69b8f6c; PR CI green (head 90902a1): adapter tests 82/82, compose-check 17/0, smoke 9/9; main CI green | PR [48167045442](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48167045442); main [48168331156](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48168331156) |
| #41 | CLOSE | closed with comment (wrapper and pinned Maven image move together); branch deleted | - |
| #44 | CLOSE | closed with comment (types follow the Node 24 runtime); branch deleted | - |
| #38 | TRY ON ITS OWN, then MERGE on CI evidence (decision of 2026-12-09) | merged as a5958db; PR CI green on 8b9217e (already on main 69b8f6c). **Local e2e E1-E11 not run: memory; covered by the Inventory suite (132 tests, 0 failures, real Postgres and Kafka, Spring Boot 4.2.0) and the stack smoke 9/9**, plus the image build (dependency layer rebuilt, not cached) and compose-check 17 PASS, 0 FAIL. Earlier local e2e attempts: 2 stopped in the local Maven build on a Windows file lock in `~/.m2`, the 3rd was stopped by the system for low memory. Main CI after the merge: **security job red**, see below | PR [48169460804](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48169460804); main [48301020470](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/runs/48301020470) (5 jobs green, security red) |
| #45 | CLOSE (decision of 2026-12-09) | closed with comment: used only in the gateway's `OrderServiceClient` (deadline and retry rules); undici 8 turns HTTP/2 on by default and requires Node >=22.19, for no benefit we need; revisit later. Branch deleted | - |
| config PR | MERGE last | `.github/dependabot.yml`: ignore semver-major updates of `@types/node` and `undici`; group `eslint`, `@eslint/*`, `typescript-eslint`, `@typescript-eslint/*`. Also the secret-scan allowlist entry below | its own PR |

### Main CI after #38: the security job (secret scan), not #38

- **What failed:** run 48301020470's security job, step "Secret scan (tracked tree and git history)", flagged one high-entropy word in `docs/release/dependabot-triage.md` at commit `f04ea31` (`com/Ah...`).
- **The cause:** the public CI-run links in this document. `f04ea31` was only on the pushed `chore/dependabot-config` branch, not on main. The CI checkout fetches every branch (`fetch-depth: 0`), so the history scan saw it. #38 changed one line of `services/inventory/pom.xml`, and the other five jobs of that run were green.
- **Not reverted:** reverting #38 would not have made main green; the commit would still be scanned.
- **The fix:** a narrow allowlist entry, high-entropy, this file only, prefix `com/Ah`, in the configuration PR. With it the local scan passes: 0 unexplained.
- **Lesson:** a branch pushed to the repository is part of the history scan of every later run.

## Second round: #54-#60 (2026-12-09)

Opened by Dependabot at 12:39Z on 2026-12-09, after the configuration of #53. Written **before** acting. Main was green on `b4d0f5a`.

**Rules for this round:**
- **Evidence:** CI only (the Go, gateway, adapter and Inventory suites against real Postgres, Kafka and Redis; the image build; compose-check; the stack smoke). No local e2e and no heavy local runs (memory).
- **Merges:** one at a time, with main CI green before the next.
- **Run links:** CI run ids go only into the PR comments and the final report, never into this document.

| PR | Package (where) | Old -> new | Kind | Decision | Reason |
|---|---|---|---|---|---|
| #54 | `github.com/twmb/franz-go` (order-orchestrator) | 1.22.3 -> 1.22.4 | patch | **MERGE** | **Runtime:** the Orchestrator's Kafka client (relay producer, inventory consumer). Go suites against real Kafka, stack smoke. |
| #55 | `github.com/twmb/franz-go/pkg/kadm` (order-orchestrator) | 1.20.0 -> 1.20.1 | patch | **MERGE** | Kafka admin client: the DLQ tool's offset listing (`internal/dlqtool`, `scripts/dlq.ps1`) and the consumer tests; same Go suites. |
| #56 | `undici` (api-identity) | 7.30.2 -> 7.30.3 | patch | **MERGE** | **Runtime:** the gateway's client to the Orchestrator (`OrderServiceClient`). Gateway suite and stack smoke. Same major as before (majors are ignored, #53). |
| #57 | `@types/node` (api-identity, dev) | 24.19.2 -> 24.19.4 | patch | **MERGE** | Type definitions only, same major as the Node 24 runtime. |
| #59 | `ioredis` (api-identity) | 6.0.0 -> 6.1.1 | minor | **MERGE** (gateway suite and smoke must pass) | **Runtime:** the gateway's Redis client (rate limit, which fails open, and the 2 s status cache). Gateway jest against real Redis, stack smoke. |
| #58 | `@nestjs/core` (api-identity) | 11.2.10 -> 12.6.3 | **major** | **CLOSE ("framework major; revisit deliberately")** | The gateway's framework. A major is a migration, not a weekly bump, and it would also split `@nestjs/core` 12 from `@nestjs/common` and `@nestjs/platform-express` 11. |
| #60 | `typescript` (api-identity, dev) | 6.0.3 -> 7.0.2 | **major** | **CLOSE ("framework major; revisit deliberately")** | The compiler of the gateway. A major changes type checking and emit, and must move with `typescript-eslint` and `ts-jest`. |

**Then, `.github/dependabot.yml`** (its own PR, "chore(dependabot): monthly, ignore NestJS and TypeScript majors"):
- every schedule monthly;
- `open-pull-requests-limit: 3`;
- ignore semver-major updates of `@nestjs/*` and `typescript`;
- the existing ignores (`@types/node`, `undici` majors) and the eslint group stay.

### Results (second round)

| PR | Decision | Result |
|---|---|---|
| #54 | MERGE | merged as 02df31a; PR CI and main CI green |
| #55 | MERGE | merged as 0ee1817; PR CI (Dependabot's own rebase onto 02df31a) and main CI green |
| #56 | MERGE | merged as 031965d; PR CI green: gateway jest 119 passed and 1 skipped (same as main), compose-check 17 PASS, smoke 9/9; main CI green |
| #57 | MERGE | merged as 553f894; PR CI and main CI green |
| #59 | MERGE | merged as ff73063; PR CI green: gateway jest 119 passed and 1 skipped against real Redis, compose-check 17 PASS, smoke 9/9; main CI green |
| #58 | CLOSE | closed with comment (framework major; revisit deliberately); branch deleted |
| #60 | CLOSE | closed with comment (framework major; revisit deliberately); branch deleted |

- **CI run ids:** in a comment on each merged PR, by design: run links stay out of the docs, so the secret scanner's allowlist is unchanged.
- **Local e2e:** not run in this round (memory). The evidence is CI: the Go, gateway, adapter and Inventory suites against real Postgres, Kafka and Redis, the image builds, compose-check and the stack smoke.
- **Configuration PR:** `.github/dependabot.yml` monthly, `open-pull-requests-limit: 3`, ignore `@nestjs/*` and `typescript` majors, with the existing ignores and the eslint group kept. It merges after the PRs above.

## Third round: #62-#65, then freeze (2026-12-09)

Opened by Dependabot after the configuration of #61 reached main. Written **before** acting. Main was green on `03d57e9`.

**Rules for this round:**
- **Evidence:** CI only; no local e2e and no heavy local runs (memory).
- **No CI links or run ids in this document.**
- **After this round, Dependabot is frozen until v1.0.1.**

| PR | Package (where) | Old -> new | Kind | Decision | Reason |
|---|---|---|---|---|---|
| #62 | `maven` image digest (Inventory build stage) | `99e61ab` -> `6cf6dbf` | digest | **CLOSE** | The `maven:3.9.16-eclipse-temurin-21` tag still resolves to `99e61ab`, so `6cf6dbf` is a different image. The wrapper (`.mvn/wrapper/maven-wrapper.properties`) and the image must use the same Maven (ADR-054), so the image is changed deliberately only. |
| #63 | `@nestjs/core` (api-identity) | 11.2.10 -> 11.2.12 | patch | **COMBINE** into one PR, `chore/nestjs-11.2.12`, then close this one pointing at it | NestJS packages are released together and must run at the same version. Merged one by one, the gateway would run on mixed NestJS versions in between. |
| #64 | `@nestjs/common` (api-identity) | 11.2.10 -> 11.2.12 | patch | **COMBINE** (as #63) | Same. |
| #65 | `@nestjs/platform-express` (api-identity) | 11.2.10 -> 11.2.12 | patch | **COMBINE** (as #63) | Same. |

**How the combined PR is built and checked:**
- **Build:** one `npm install` of the three exact versions in `services/api-identity`.
- **Lockfile check:** the diff may touch only these packages and their own transitive dependencies.
- **Local checks:** the gateway's lint, `tsc` and tests.
- **CI:** gateway jest against real Postgres and Redis, the image build, compose-check, the stack smoke.

**Then, `.github/dependabot.yml`** (its own PR, "chore(dependabot): group NestJS, ignore the Maven image"):
- a `nestjs` group (`@nestjs/*`), so its packages come in one PR;
- an ignore rule for the `maven` image in the Inventory docker entry (pinned together with the wrapper, changed deliberately);
- monthly schedules, the limit of 3 and every earlier rule stay.

### Results (third round)

| PR | Decision | Result |
|---|---|---|
| #62 | CLOSE | closed with comment (the 3.9.16 tag still resolves to the current digest; a different image; the wrapper and the image use the same Maven; changed deliberately only); branch deleted |
| #63, #64, #65 | COMBINE | combined in #66 (merged as ed99a24): `@nestjs/core`, `@nestjs/common`, `@nestjs/platform-express` 11.2.10 -> 11.2.12 together. The lockfile diff touches only the root entry and these three entries; no transitive dependency changed version. Local: lint and `tsc` clean, gateway tests 119 passed and 1 skipped. CI on the PR: gateway jest 119 passed and 1 skipped against real Postgres and Redis, adapter 82/82, Inventory 132/0, compose-check 17 PASS, smoke 9/9; main CI green. Dependabot closed the three PRs itself once main had 11.2.12, and deleted their branches; each has a comment pointing at #66 |

- **Configuration PR:**
  - a `nestjs` group (`@nestjs/*`);
  - an ignore rule for the `maven` image in the docker entry (only the Inventory Dockerfile uses it);
  - monthly schedules, the limit of 3 and every earlier rule kept.
- **Local e2e:** not run (memory). The evidence is CI.
- **Dependabot is frozen until v1.0.1:** no more triage rounds before that release.

## Maven: the wrapper and the image are bumped together (v1.0.1)

- **Two places, one version:** the Maven of `services/inventory/.mvn/wrapper/maven-wrapper.properties` (local development, `./mvnw`) and the Maven of the pinned image in `services/inventory/Dockerfile` (image build and CI, ADR-054) must be the same version.
- **Bump both in one PR:** the image tag in the comment, the digest of that tag, and the wrapper's `distributionUrl` with its `distributionSha256Sum`.
- **Dependabot ignores the `maven` image** since PR #67, so it never proposes one side alone. It still proposes wrapper bumps; those are closed or combined by hand (#41 was closed for this reason).
- **Checks:**
  - release-check R6 (`scripts/release/maven-consistency.mjs`) fails when the wrapper's version and the image tag differ;
  - CI also checks that the tag resolves to the pinned digest (`--resolve-digest`), so a digest from a different image (#62) fails too.
