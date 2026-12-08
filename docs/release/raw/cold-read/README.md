# Task 33 cold read-through (raw)

**Method:** two faults were injected into the running Docker stack. Recovery used only commands copied from `docs/runbook.md`, each logged with its runbook section. The drivers were throwaway scripts (`.run/cold-read-1.ps1`, `.run/cold-read-2.ps1`, not committed); their full output is in this folder.

## Fault 1: payment adapter down (`fault1-adapter-down.txt`)

- **Seen:**
  - one order went PENDING, then PAYMENT_UNKNOWN within 12 s;
  - the attempts query (section 5) listed its attempt as UNKNOWN;
  - `/admin/exceptions` listed it as kind `PAYMENT_UNKNOWN`;
  - the metrics showed `orchestrator_payment_attempts_open{status="UNKNOWN"} 1` and `orchestrator_reconciler_checks_total{outcome="error"} 1`.
- **Recovery, as the runbook says:** start the adapter (section 2, one service). 8 s later the reconciler had CONFIRMED the order, and a manual reconcile then answered 409, as the runbook says it does for a settled order. **Exactly 1 charge** for the order.

## Fault 2: Kafka down (`fault2-kafka-down.txt`)

- **Seen:**
  - the order was accepted (201, PENDING) and stayed PENDING for 40 s;
  - one unpublished outbox row;
  - `orchestrator_outbox_oldest_unpublished_age_seconds 44.693102`;
  - `orchestrator_relay_publish_errors_total 2`;
  - `docker compose ps -a kafka` showed `exited`.
- **Recovery:** `docker compose up -d --wait kafka`. The order reached CONFIRMED, the outbox had 0 unpublished rows, and every service was healthy.

## Where the runbook was wrong or missing, and the fix (in this PR)

| # | Found | Fix |
|---|---|---|
| 1 | "Stuck PENDING": the query filters `created_at < now() - 1 minute`, so during a fresh outage it showed **0 rows** while the order was stuck | Said explicitly: lower or remove the age filter during an incident |
| 2 | Part 2, "Outbox oldest age", step 1 said to check Kafka with `dev.ps1 verify`. That is dev mode only, and in the stack it checks the wrong thing | `docker compose ps -a kafka` first; `dev.ps1 verify` only in dev mode. The same fix in "Rate limiting failing open" |
| 3 | "Reading a metric" hard-coded one regular expression, so each symptom needed a hand-edited command | A generic block with `$url` and `$pattern` (runbook-tested) |
| 4 | `/admin/exceptions` returns every exception, newest first, here a long list of old `CANCEL_AFTER_CHARGE` items, with no hint how to find one order | `.items \| Where-Object orderId -eq ...` and by `kind` |

**After the fixes:** `scripts/runbook-test.ps1` passed **14 of 14** blocks (`docs/release/raw/runbook-test/runbook-test.json`).
