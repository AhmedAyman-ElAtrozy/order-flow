# Failure policy: every component that retries

What each part of OrderFlow retries, how often, whether it ever stops, and what happens at the end. Values are the defaults (env overridable); "bounded" means the retries end on their own.

**Order of writing:** Task 28 asked for this document *before* the code. It was written after the Task 28 code, from that code; the rows below were checked against it.

## The table

| Component | What is retried | Back-off and cap | Bounded? | At the end |
|---|---|---|---|---|
| **Gateway → Orchestrator** (`OrderServiceClient`) | the HTTP call, **once**, only on a connection failure (refused or reset; no response at all), and only for safe calls: `GET`s and `POST /orders` (it carries an `Idempotency-Key`). Never `POST /orders/{id}/cancel` or `POST /admin/orders/{id}/reconcile` | immediate; one deadline `ORCHESTRATOR_TIMEOUT_MS` = 3 s covers both tries | yes: 2 tries | **503** to the client (no upstream text). A timeout is never retried: the call may have happened |
| **Orchestrator consumer** (`orderflow.inventory.v1`), **transient** failure | the same record | 500 ms doubling, cap 30 s (`CONSUMER_RETRY_INITIAL`, `CONSUMER_RETRY_MAX`) | **no**: forever, offset never committed (rules 3 and 4) | when the cause clears, the record is applied once. Alert `ConsumerRetriesGrowing` |
| **Orchestrator consumer**, **permanent** failure | the same record | 500 ms doubling (`CONSUMER_PERMANENT_RETRY_INITIAL`), cap 30 s | yes: 5 attempts (`CONSUMER_PERMANENT_MAX_ATTEMPTS`) | **DLQ** `orderflow.inventory.v1.dlq`: bytes unchanged, `x-dlq-reason HANDLER_FAILED`, `x-dlq-attempts`; then the offset is committed. ERROR log, `orchestrator_dlq_forwards_total`, alert `DLQGrowing` |
| **Orchestrator consumer**, envelope problem (`NOT_JSON`, `ENVELOPE_INVALID`, `DATA_INVALID`, `KEY_MISMATCH`) | nothing: the same bytes fail the same way | none | 1 attempt | **DLQ** at once (`x-dlq-attempts 1`), then commit |
| **Orchestrator consumer**, DLQ send fails | the DLQ send (it is a Kafka error: transient) | as transient | **no** | the source offset is not committed until the DLQ acks |
| **Inventory consumer** (`orderflow.orders.v1`), transient / permanent / envelope | same rules as the Orchestrator, Spring `DefaultErrorHandler` with a back-off per failure class | transient 500 ms doubling to 30 s (`INVENTORY_RETRY_*`); permanent 500 ms doubling (`INVENTORY_PERMANENT_RETRY_INITIAL_MS`) | transient no; permanent 5 attempts (`INVENTORY_PERMANENT_MAX_ATTEMPTS`) | as above, DLQ `orderflow.orders.v1.dlq`, `commitRecovered` |
| **Orchestrator outbox relay** | the same row (the oldest unpublished one, `seq` order) | 1 s between tries; each send bounded by a 30 s deadline (ADR-044) | only a **permanent** error (record too large, invalid record, invalid topic, authorization; `relay.IsPermanent`, ADR-050) **while a broker answers** counts; 10 counted failures (`RELAY_QUARANTINE_AFTER`). Retriable errors, timeouts (including the 30 s deadline), network and unknown errors never count, nor does anything during an outage: retried forever | **QUARANTINE** (`quarantined_at`, ADR-046): ERROR log, `orchestrator_relay_quarantined_total`. Later rows of the same order are held; other orders flow. A human releases it (`scripts/outbox.ps1 release`) |
| **Inventory outbox relay** | the same row | 1 s doubling to 30 s (`INVENTORY_RELAY_RETRY_BACKOFF_MS`, `_MAX_BACKOFF_MS`); each send bounded by `INVENTORY_RELAY_SEND_TIMEOUT_MS` (30 s) | only a **permanent** error (`SendFailureClassifier`, ADR-050) while a broker answers counts; 10 counted failures (`INVENTORY_RELAY_POISON_THRESHOLD`); retriable, timeout, network and unknown errors and an outage count nothing | **QUARANTINE**, same as above, `inventory_relay_quarantined_total` |
| **Payment initiator** (Orchestrator → adapter `POST /payments`) | an attempt left `INITIATING` (crash or timeout before the answer was stored), resumed with the **same** `attemptId` | resumed when older than `PAYMENT_RESUME_AFTER` (20 s) | yes: `PAYMENT_RESUME_MAX_TRIES` (5) calls | the attempt becomes **UNKNOWN** (never FAILED, rule 11); the reconciler takes over. A 4xx from the adapter: **UNKNOWN** with alert `ADAPTER_REJECTED` |
| **Reconciler** (Orchestrator → adapter `GET /payments/{attemptId}`, never charges) | `UNKNOWN` attempts (first after `PAYMENT_UNKNOWN_CHECK_AFTER` 5 s) and `PENDING` ones (after `PAYMENT_PENDING_CHECK_AFTER` 2 min: a callback can be lost) | per-attempt back-off up to `PAYMENT_RECONCILE_MAX_BACKOFF` (5 min) | **no**: never given up. At most `PAYMENT_RECONCILE_MAX_PER_HOUR` (30) checks per attempt per hour, then deferred to the next hour | stays UNKNOWN and listed in `/admin/exceptions`; alerts `PaymentAttemptsStuckUnknown`, `ReconcileBudgetExhausted`. An ops_admin can reconcile by hand |
| **Adapter callback dispatcher** (adapter → `POST /internal/payment-callbacks`) | one signed callback | `PAYMENT_CALLBACK_RETRY_BASE_MS` 1 s doubling, cap `PAYMENT_CALLBACK_MAX_BACKOFF_MS` 60 s | **no** for unreachable / 5xx (retried forever; at `PAYMENT_CALLBACK_ALERT_AFTER_TRIES` = 10 an ERROR line and `payment_adapter_callbacks_undelivered_total`, once). **yes** for 400/401: no retry | 400/401: **DEAD** (the receiver will never accept it); alert `CallbacksDead`. The outcome still arrives: the reconciler's PENDING check |
| **Adapter background workers** (delayed outcomes, dispatcher polling) after a database error | the next poll | doubling to `PAYMENT_WORKER_MAX_BACKOFF_MS` (30 s) | no | resumes when the database is back |
| **Expiry worker** | PENDING orders older than `ORDER_EXPIRY_AFTER` (15 min), every `ORDER_EXPIRY_INTERVAL` (30 s) | the next tick | no (each tick tries again) | CANCELLED (reason EXPIRED) with OrderCancelled in the outbox. PAYMENT_PENDING / PAYMENT_UNKNOWN never expire (rules 13 and 14) |
| **Retention jobs** (both services, ADR-048) | the next run | every hour (`RETENTION_INTERVAL`, `INVENTORY_RETENTION_INTERVAL_MS`) | no | a failed run is logged (WARN); the next run continues. Never deletes an unpublished or quarantined outbox row |

## Transient or permanent (consumers)

`consumer.Transient` (Go) and `FailureClassifier.isTransient` (Java) read the whole cause chain (ADR-045):

- **Transient (retry forever):**
  - connection refused, reset or closed; timeouts;
  - Postgres classes `08` (connection), `53` (resources, e.g. too many clients), `57P0x` (shutdown), and `40001` serialization failure, `40P01` deadlock, `55P03` lock not available;
  - Spring's transient and resource-failure data-access exceptions, `CannotCreateTransactionException`, the Hikari pool timeout;
  - every Kafka client error.
- **Permanent (bounded, then DLQ):** everything else. That is a constraint violation that is not the inbox duplicate (`23xxx`), bad data (`22xxx`), a bug (`42xxx`, a NullPointerException, an IllegalStateException).
- **When unsure about infrastructure: transient.** A stalled partition is visible and recovers by itself; a good record dead-lettered during an outage needs a human.

## What is never done

- No consumer commits an offset before its database transaction or its DLQ send is acknowledged (rule 4).
- No relay skips a row or marks one published without a broker ack (rule 7). A quarantined row is set aside, not skipped: its order waits.
- No payment timeout becomes FAILED, and no PENDING or UNKNOWN order is cancelled or expired (rules 11, 13, 14).
- Nothing deletes an unpublished or quarantined outbox row, and no inbox row is deleted before twice the topic retention (ADR-048).
- No new Kafka topic, and no payment event on Kafka (rule 18).

## Where to look

[docs/runbook.md](runbook.md): one section per alert, including DLQ review and replay (`scripts/dlq.ps1`) and quarantine release (`scripts/outbox.ps1`).
