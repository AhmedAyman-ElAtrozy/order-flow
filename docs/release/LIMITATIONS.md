# OrderFlow v1.0.0: known limitations

**An honest list.** Each item says what it means and where the evidence or the decision is. The defect register ([defects.md](defects.md)) has the full triage: 76 items, **no open Critical or Major**.

## By design (what this project is)

- **The client is fictional and payments are simulated.**
  - The users are synthetic seed accounts, and unit prices come from the client.
  - The payment adapter decides each outcome by a deterministic scenario. No real money moves and no real provider is called.
  - There is no settlement, refund or chargeback: a payment contradiction is only flagged for a human ([ADR 0015](../adr/0015-simulated-payments-and-fictional-client.md)).
- **Performance numbers are latency on one laptop, not a capacity claim.**
  - The four services, Postgres, Kafka, Redis and the load generator shared one 16 GB laptop.
  - End-to-end p95 stayed flat from 5 to 25 orders/s, so the load never reached saturation, and each level ran once ([docs/perf/after-2026-12-07.md](../perf/after-2026-12-07.md)).

## Infrastructure

- **One Kafka broker, replication factor 1.** Losing the `kafka-data` volume loses events not yet consumed. Topics keep records for 7 days, so a consumer down longer than that loses unconsumed events ([runbook, recovery limits](../runbook.md#8-recovery-limits)).
- **One Postgres, no replica.** Recovery is from `pg_dump` backups. The restore drill passed once: all four schemas wiped and restored, 23 tables identical, invariants before and after ([raw/restore-drill/drill.log](raw/restore-drill/drill.log)).
- **No TLS between services,** nor to Postgres, Redis or Kafka, and **no Kafka authentication or ACLs.** Integrity and authentication come from the JWT, the HMAC on callbacks and the service token, not from the network (D-03, D-04).
- **Redis has no persistence,** by choice (rule 15): a restart forgets the rate-limit buckets and the 2 s cache.

## Security and secrets

- **One RS256 key pair, no `kid`, no rotation window:** rotating it logs everyone out (D-01; runbook section 6 has the steps).
- **Static shared payment secrets** (`PAYMENT_SERVICE_TOKEN`, `PAYMENT_CALLBACK_SECRET`) with no dual-value window. During a rotation, payments go UNKNOWN or callbacks go DEAD, and reconciliation settles them (D-02).
- **Dev-grade secret handling:**
  - secrets are random per installation (`node scripts/init-env.mjs`) and git-ignored, but they live in a plain `.env` file;
  - the dev key PEMs are mode 0644 on Linux and macOS so non-root containers can read them (ADR-051);
  - a real deployment needs a secret store.
- **The Maven vulnerability scan was not run:**
  - OWASP dependency-check needs the full NVD download;
  - the Inventory dependency tree is listed (`G6`, [raw/security/maven-dependency-tree-inventory.txt](raw/security/maven-dependency-tree-inventory.txt)), and Dependabot watches Maven weekly;
  - npm audit (0 high or critical) and govulncheck (0 reachable findings) **did** run, and run in CI (D-05).
- **No password reset, lockout or MFA,** and the login rate limit is per socket IP (D-07, D-08).

## Operations

- **Dead callbacks need the reconciler:** a callback the Orchestrator rejects (400 or 401) is never resent. The reconciler's PENDING check settles the order after 2 minutes (D-31).
- **A DLQ'd event needs a human:** review, decide, then replay with `scripts/dlq.ps1`. `dlq.ps1` and invariant I9's DLQ check need the Kafka port on the host (the dev overlay); in the Docker stack I9 reports "DLQ not readable" (D-44).
- **Admin tooling is PowerShell** (`scripts/*.ps1`): the demo, the runbook test, the regression and the e2e target Windows. The stack, the smoke test and CI are cross-platform.

## Evidence gaps

- **Restart/replay scenarios S2, S3, S3b, S4, S5, S6, S7 and S8 were NOT run for this release:**
  - refused below the 2.5 GB memory floor in the final regression (three attempts);
  - refused again at Gate #4: one scenario at a time, after a 60 s wait and one retry each, at 2420-2495 MB free ([raw/gate4/scenarios-driver.log](raw/gate4/scenarios-driver.log)).

  S1 ran and passed; S1-S8 passed in Week 3; F1-F7 passed in the final regression ([regression-report.md](regression-report.md)). This is why the scorecard rates "Correctness and invariants" and "Failure recovery" Partially met.
- **One flaky test, not reproduced and with the root cause unknown:** `TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows` failed once in three runs (D-66). Its setup now fails loudly with the cause.

## Still open in the defect register

Every item with status "Known limitation" is open by decision, with its reason: 24 Minor and 14 Cosmetic. No Critical and no Major item is open ([defects.md, totals](defects.md#totals-counted-from-the-register-above)).
