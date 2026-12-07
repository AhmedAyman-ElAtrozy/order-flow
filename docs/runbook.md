# OrderFlow runbook

For each alert in [ops/alerts.yml](../ops/alerts.yml): the metric behind it, what it means, and what the operator does. Metrics are scraped from each service's **internal** listener (never the public port, rule 17):

| Service | Metrics endpoint (default) | Env |
|---|---|---|
| api-identity (gateway) | `http://127.0.0.1:9101/metrics` | `METRICS_HOST`, `METRICS_PORT` |
| order-orchestrator | `http://127.0.0.1:9102/metrics` | `METRICS_HOST`, `METRICS_PORT`, `METRICS_STUCK_UNKNOWN_AFTER` (5m) |
| inventory | `http://127.0.0.1:9103/actuator/prometheus` (also `/actuator/health`) | `INVENTORY_METRICS_HOST`, `INVENTORY_METRICS_PORT` |
| payment-adapter | `http://127.0.0.1:9104/metrics` | `METRICS_HOST`, `METRICS_PORT` |

**Following one order:** `.\scripts\trace-order.ps1 <orderId or correlationId>` merges the JSON log lines of all four services (`.run\logs\*.log`), sorted by time. Every service writes `timestamp`, `level`, `service`, `message`, `correlationId` and, when known, `orderId`.

**Where the data is:** admin SQL (dev) for the outboxes and attempts; `GET /admin/exceptions` (support or ops_admin) for orders that need a human; the DLQ topics `orderflow.orders.v1.dlq` and `orderflow.inventory.v1.dlq` (`kafka-console-consumer --property print.headers=true`).

## Outbox oldest age over 60 s

- **Alert:** `OutboxOldestUnpublishedOver60s`.
- **Metrics:** `orchestrator_outbox_oldest_unpublished_age_seconds`, `inventory_outbox_oldest_unpublished_age_seconds`, plus `*_outbox_unpublished` for the backlog size.
- **Meaning:** state changes are committed but the events announcing them are not on Kafka. Orders stop moving (Inventory never hears of new orders, or the Orchestrator never hears of reservations). Nothing is lost: the rows stay in the outbox.
- **Do:**
  1. Is Kafka up (`.\scripts\dev.ps1 verify`)?
  2. Does the relay have a leader (`*_relay_leader`, next section)?
  3. Is `*_relay_publish_errors_total` rising? Then the relay logs say why (`publish failed, will retry the same row` with `seq`, `eventId` and `orderId`).
  4. A single row failing again and again blocks every row behind it (ordering). See "A relay stopped".

## A relay stopped

- **Alerts:** `RelayNotRunning`, `RelayPublishErrors`.
- **Metrics:** `orchestrator_relay_leader` and `inventory_relay_leader` (1 on the instance holding the advisory lock; the sum over instances must be 1); `*_relay_publish_errors_total`.
- **Meaning:** no instance is publishing (no leader: the database session holding the lock is gone and no instance could take it), or the leader cannot publish (Kafka down, or a poison row).
- **Do:**
  1. With no leader, check that the service runs and reaches Postgres; a restart re-takes the lock.
  2. During a Kafka outage each send fails after 30 s (Orchestrator, ADR-044) or `INVENTORY_RELAY_SEND_TIMEOUT_MS` (Inventory), so the error counter rises once per failed send; the row stays unpublished and is sent again. With errors and Kafka up, find the failing `seq` in the log. A row whose send keeps failing with a **permanent** error (record too large, invalid record or topic, authorization) while the broker answers is quarantined after 10 counted failures (next section). Retriable errors (leader election, not enough replicas, request timeout), timeouts and network errors are never counted: the row is retried until they stop (ADR-050).
  3. Never mark a row published by hand: that loses the event.

## Outbox row quarantined

- **Alert:** `OutboxRowQuarantined`.
- **Metrics:** `orchestrator_relay_quarantined_total`, `inventory_relay_quarantined_total`; the gauges `orchestrator_outbox_quarantined`, `inventory_outbox_quarantined` (rows set aside, not released). `*_outbox_oldest_unpublished_age_seconds` keeps growing too.
- **Meaning:**
  - One row's send failed `RELAY_QUARANTINE_AFTER` / `INVENTORY_RELAY_POISON_THRESHOLD` times (default 10) with a **permanent** Kafka error while the broker was reachable, so it is the row, not Kafka. Counted errors only (ADR-050): record too large, invalid record, invalid topic, topic or cluster authorization failed, policy violation, unsupported message format, invalid acks. Go: `relay.IsPermanent`; Inventory: `SendFailureClassifier`.
  - The relay set it aside (ADR-046) and keeps publishing other orders. **That order's later events are held back** until the row is released, so the order waits.
  - An outage never quarantines anything: failures are only counted while a broker answers.
  - A transient error never quarantines anything either, even with the broker answering: leader election, not enough in-sync replicas, request timeout, the 30 s no-ack deadline, network errors, producer-session errors, `UNKNOWN_SERVER_ERROR` and any unrecognised error are logged (`not counted toward quarantine`) and the row is retried forever. If the outbox age grows with no quarantine, look for those WARN lines.
  - **Authorization caveat:** a missing ACL on the topic is permanent for every row, so rows are quarantined one per 10 tries until it is fixed; fix the ACL, then release them in `seq` order.
- **Do:**
  1. `.\scripts\outbox.ps1 list-quarantined` shows `seq`, `eventId`, `orderId`, the failure count and how many rows are held behind it.
  2. Read the relay's ERROR line (`outbox row QUARANTINED`, same `seq`) for the cause, and fix it.
  3. `.\scripts\outbox.ps1 release <seq> -Service orchestrator|inventory`. The row is sent next for its order, then the held rows, in order. If it fails again it is quarantined again after the threshold.
  4. Never delete a quarantined row or mark it published by hand: the order would never get that event.

## DLQ growth

- **Alert:** `DLQGrowing`.
- **Metrics:** `orchestrator_dlq_forwards_total` (from `orderflow.inventory.v1`), `inventory_dlq_forwards_total` (from `orderflow.orders.v1`); `*_kafka_records_total{outcome="dlq"}`.
- **Meaning:** a record could never be processed. It was copied unchanged to `<topic>.dlq` with `x-dlq-*` headers, and its offset was committed, so the partition keeps moving. Two cases:
  - envelope problems: not JSON, invalid envelope or data, key mismatch; `x-dlq-attempts` is 1;
  - `HANDLER_FAILED`: a permanent handler failure after the bounded retries (`x-dlq-attempts` 5, ADR-045).

  A dead-lettered record wrote nothing, not even its inbox row.
- **Do:**
  1. `.\scripts\dlq.ps1 list` shows counts per partition and the latest records with their headers. `.\scripts\dlq.ps1 show <partition> <offset> -Topic orders|inventory` shows one record's bytes.
     - `-Topic orders` is `orderflow.orders.v1.dlq`, dead-lettered by Inventory.
     - `-Topic inventory` is `orderflow.inventory.v1.dlq`, dead-lettered by the Orchestrator.
  2. Read `x-dlq-reason` and `x-dlq-error`, plus the consumer's ERROR line with the same `partition` / `offset`. Fix the cause first: a producer bug, a handler bug, bad data.
  3. **Decide** what the DLQ'd event left behind. These need a human decision before (or instead of) a replay:
     - a DLQ'd **OrderCancelled** leaves the reservation RESERVED forever (stock leak) while the order is CANCELLED. Invariant **I9** lists these orders;
     - a DLQ'd **OrderConfirmed** leaves the reservation RESERVED instead of COMMITTED (also listed by I9);
     - a DLQ'd **OrderCreated** leaves the order PENDING until expiry cancels it (15 min). After that a replay is answered "already answered" or "nothing to release"; replay **before** the expiry if the order should proceed;
     - a DLQ'd **InventoryReserved / InventoryRejected** leaves the order PENDING. Expiry cancels it and the release follows. A replay after the expiry is ignored as stale.
  4. `.\scripts\dlq.ps1 replay <partition> <offset> -Topic orders|inventory` produces the **original bytes** to the source topic and partition (`x-original-topic`, `x-original-partition`) with an `x-replayed-from` header.
     - The consumers' inbox and the status guards make a replay of an already applied event a no-op, so a replay is safe even twice (ADR-047, ADR-048).
     - A record dead-lettered for an **envelope problem** is refused: the same bytes fail the same way. Use `-Force` only after fixing the consumer that rejected it.
  5. After the replay, check the order (`GET /orders/{id}`, `.\scripts\trace-order.ps1 <orderId>`) and that I9 no longer lists it.

## Consumer retries growing

- **Alert:** `ConsumerRetriesGrowing`.
- **Metrics:** `orchestrator_kafka_records_total{outcome="retry"}`, `inventory_kafka_records_total{outcome="retry"}`.
- **Meaning:** a consumer keeps retrying the same record because of a transient failure (the database is down or failing). It never skips it and never commits its offset (rules 3 and 4), so that partition is stalled.
- **Do:**
  1. Check Postgres (`*_metrics_db_up`, `*_db_pool_connections`, `hikaricp_connections`) and the consumer's WARN lines `transient failure, will retry (offset NOT committed)`.
  2. When the cause clears, the record is applied once; the inbox drops any repeat.

## Callbacks DEAD

- **Alerts:** `CallbacksDead`, `CallbacksUndelivered`.
- **Metrics:** `payment_adapter_callbacks{status="DEAD"}` (gauge); `payment_adapter_callbacks_undelivered_total` (counted once per callback that reached `PAYMENT_CALLBACK_ALERT_AFTER_TRIES`, default 10); `payment_adapter_callbacks{status="PENDING"}`.
- **Meaning:**
  - **DEAD:** the Orchestrator answered 400 or 401, so it will never accept that callback. This is usually a callback secret mismatch between the two services; else a bug.
  - **Undelivered:** the Orchestrator was unreachable or answered 5xx for many tries. The adapter keeps retrying.
  - In both cases the payment outcome is still safe: the Orchestrator's reconciler GETs PENDING attempts after `PAYMENT_PENDING_CHECK_AFTER` (2 min) and applies the result.
- **Do:**
  1. Compare `PAYMENT_CALLBACK_SECRET` on both sides.
  2. Check the Orchestrator's `orchestrator_callbacks_received_total{result="rejected_signature"|"rejected_timestamp"}` and its clock (5-minute window).
  3. DEAD rows are never resent automatically. Once the cause is fixed, reconciliation settles the orders.

## Attempts stuck UNKNOWN

- **Alert:** `PaymentAttemptsStuckUnknown`.
- **Metrics:** `orchestrator_payment_attempts_stuck_unknown` (UNKNOWN for longer than `METRICS_STUCK_UNKNOWN_AFTER`), `orchestrator_payment_attempts_unknown_oldest_age_seconds`, `orchestrator_payment_attempts_open{status="UNKNOWN"}`, `orchestrator_reconciler_checks_total{outcome}`.
- **Meaning:** the outcome of a payment is not known: a timeout, a 5xx or the adapter down. Money may have moved. These orders never expire (rule 14) and are listed as `PAYMENT_UNKNOWN` in `/admin/exceptions`.
- **Do:**
  1. Is the adapter up? `orchestrator_reconciler_checks_total{outcome="error"}` rising means its GETs fail.
  2. After it recovers, `POST /admin/orders/{id}/reconcile` (ops_admin) checks one order now.
  3. Never cancel such an order by hand (rule 13).

## Reconcile budget exhausted

- **Alert:** `ReconcileBudgetExhausted`.
- **Metric:** `orchestrator_reconcile_budget_exhausted_total`.
- **Meaning:** an attempt used its `PAYMENT_RECONCILE_MAX_PER_HOUR` checks (30) and is deferred to the end of its hour window. It is not given up. This usually happens during a long adapter outage.
- **Do:** after the cause is fixed, reconcile the listed orders by hand (`POST /admin/orders/{id}/reconcile`); the admin call is not limited by the budget.

## ADAPTER_REJECTED exceptions

- **Alert:** `AdapterRejected`.
- **Metric:** `orchestrator_adapter_rejected_total`. Also `/admin/exceptions` kind `ADAPTER_REJECTED`.
- **Meaning:** the payment adapter answered 4xx. That is never a decline; it is a bug or a misconfiguration, most often a wrong `PAYMENT_SERVICE_TOKEN`. While it lasts **every** new payment goes UNKNOWN, and reconciliation is rejected too.
- **Do:**
  1. Compare `PAYMENT_SERVICE_TOKEN` on the Orchestrator and the adapter.
  2. The adapter logs `service_auth_failed` (never the token).
  3. Fix it, restart, then reconcile the listed orders.

## Rate limiting failing open

- **Alert:** `GatewayRedisFailOpen`.
- **Metric:** `gateway_rate_limit_fail_open_total`.
- **Meaning:** Redis is unavailable, and the gateway allows requests without a rate-limit decision (rule 15: fail open). Login brute-force protection is off while this lasts.
- **Do:** restore Redis (`.\scripts\dev.ps1 verify`). Nothing else depends on it.

## Gateway 5xx

- **Alert:** `Gateway5xx`.
- **Metrics:** `gateway_http_requests_total{status_class="5xx"}` by `route`; the Orchestrator's `orchestrator_http_requests_total` by `route`.
- **Meaning:**
  - 503 means the Orchestrator was unreachable or timed out (3 s);
  - 500 means a bug.
- **Do:** look up the correlationId in the gateway's ERROR lines, then `.\scripts\trace-order.ps1 <correlationId>`.

## Retention (no alert)

- **Kafka:** every topic keeps records for 7 days (`retention.ms`, set and checked by `.\scripts\create-topics.ps1`, `TOPIC_RETENTION_DAYS`).
- **Databases:** a retention job in each service, hourly, in small batches (ADR-048):
  - deletes **published** outbox rows older than 7 days;
  - deletes inbox rows (`processed_events`, `callback_inbox`) older than 14 days. That is at least twice the topic retention; the services refuse to start otherwise.
  - An unpublished or quarantined outbox row is **never** deleted.
- **A replay after a prune is still harmless:**
  - Inventory: `UNIQUE(order_id)` and the status-guarded release and commit (`ReplayAfterPruneTest`).
  - Orchestrator: an inventory result whose inbox row is gone acts like a new stale result, which the guarded transition ignores (`TestDuplicateStaleAndOutOfOrderResultsChangeNothing`).
- Watch `retention pruned` (INFO) and `retention run failed` (WARN) in the logs.

## Checking the rules

```powershell
docker run --rm --entrypoint promtool -v ${PWD}\ops\alerts.yml:/r.yml prom/prometheus:v3.5.0 check rules /r.yml
```

An optional Prometheus for local use is in `docker-compose.observability.yml` (profile `observability`, not started by default; it needs about 6 GB free on this machine).
