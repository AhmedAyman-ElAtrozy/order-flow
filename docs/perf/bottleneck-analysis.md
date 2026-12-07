# Bottleneck analysis (Task 30), written BEFORE any code change

Sources (all committed):

- the baseline report `docs/perf/baseline-2026-12-07.md` and its raw files `docs/perf/raw/baseline/`;
- the per-stage breakdown `docs/perf/raw/analysis/stages-baseline.json`, made by `scripts/perf/stages.mjs` from `orders.order_history` (one `clock_timestamp()` per transition) for every order of each baseline level.

## What the data shows

**1. Nothing is saturated.** At all three levels (5, 10, 25 req/s):

- the target rate was achieved, with 0% errors and 0% 429s;
- request latency p95 is at most 14.2 ms for `POST /orders` and at most 6.8 ms for reads;
- average CPU during the run was 19.5 / 21.7 / 24.8%;
- the outbox backlog peaked at 4 / 7 / 18 rows (Orchestrator) and was never older than 0.26 s.

There is no queue building up anywhere, so throughput is not what limits the system at these levels.

**2. End-to-end completion is almost flat with load**, so it is not caused by load. Creation to final state: p50 485.1 / 539.8 / 546.6 ms; p95 812.5 / 823.5 / 840.6 ms.

**3. Per stage** (from `stages-baseline.json`; average / p95 / max, ms):

| Stage | 5 req/s | 10 req/s | 25 req/s |
|---|---|---|---|
| created → STOCK_RESERVED | 265.1 / 447.1 / 583.5 | 286.8 / 454.8 / 531.1 | 296.6 / 463.8 / 524.1 |
| STOCK_RESERVED → PAYMENT_PENDING | 218.5 / 455.9 / 493.1 | 235.8 / 463.8 / 499.4 | 235.8 / 466.7 / 503.2 |
| PAYMENT_PENDING → CONFIRMED | 17 / 21.7 / 137.7 | 15.5 / 18.9 / 63.9 | 16.2 / 21.5 / 55.2 |
| created → CONFIRMED | 500.6 / 812.5 / 1092.2 | 538.1 / 823.5 / 969.3 | 548.7 / 840.6 / 1018 |

**Reading the table:**

- **STOCK_RESERVED → PAYMENT_PENDING is the payment initiator picking the order up.** When it finds no work it sleeps `PAYMENT_INITIATOR_INTERVAL` (500 ms) before looking again (`internal/workers/payment/initiator.go`, `loop`). An order that becomes STOCK_RESERVED at a random moment therefore waits a uniform 0–500 ms: an average near 250 ms and a maximum near 500 ms. That is what was measured (max 493.1 / 499.4 / 503.2 ms). Average 218.5–235.8 ms is **about 43% of the end-to-end average**, and the work itself takes a few ms.
- **created → STOCK_RESERVED contains two waits of up to 250 ms each, plus the work:**
  - the Orchestrator relay's poll (`RELAY_POLL_INTERVAL`) before OrderCreated is published;
  - Inventory's relay poll (`INVENTORY_RELAY_POLL_INTERVAL_MS`) before InventoryReserved is published;
  - Kafka and the two consumers.

  Two uniform 0–250 ms waits average about 250 ms together, close to the measured 265–297 ms.
- **PAYMENT_PENDING → CONFIRMED (the adapter call and storing the answer) is the real work: about 16 ms.**

So roughly 95% of the time from order to confirmation is spent in three idle polls, not doing work. The **largest single component** is the payment initiator's idle wait.

## Alternatives considered

| Candidate | Evidence | Verdict |
|---|---|---|
| **Payment initiator idle poll (500 ms)** | One component: average 218.5–235.8 ms, max equal to its interval, at every level | **Chosen** |
| Relay poll intervals (250 ms × 2 relays) | Together 265–297 ms average, but two components in two services, each about half the initiator's share. The relay is the rule-7 component (one leader, `seq` order, ack before mark); touching both relays is two changes | Not this task; it would be the next candidate |
| Serial synchronous relay publishing | Backlog at most 18 rows and 0.24 s old at 25 req/s: the relay keeps up | Not a bottleneck at these levels |
| A slow query or missing index | Request p95 at most 14.2 ms; the per-stage gaps match poll intervals, not query times. `pg_stat_statements` was not needed: no stage has unexplained time | Not a bottleneck |
| Connection pool sizes | No errors, no latency growth with load | Not a bottleneck |
| JSON handling | Covered by the request latencies above | Not a bottleneck |
| Payment initiator concurrency (4) | PAYMENT_PENDING → CONFIRMED is about 16 ms and does not grow; no work queue builds | Not a bottleneck |

## How to fix the chosen one

| Option | Change | Cost and risk |
|---|---|---|
| (a) Lower `PAYMENT_INITIATOR_INTERVAL` to 100 ms | 1 line | Every idle goroutine (4 per instance) polls the database 5x more often, all day, even with no orders; the wait still averages about 50 ms |
| **(b) Wake the initiator when an order becomes STOCK_RESERVED** | The consumer, after it commits an InventoryReserved that moved an order to STOCK_RESERVED, sends a non-blocking signal on a 1-slot channel; one idle initiator loop wakes at once instead of finishing its sleep. The 500 ms poll stays as the fallback | No extra idle load. Correctness unchanged: the signal is only a hint, sent **after** the commit, and the order is still claimed by the same `InitiateNext` query (rule 11 untouched). It works across instances: the instance that consumed the result can initiate it |
| (c) Postgres `LISTEN/NOTIFY` | A listener connection and reconnect handling | More moving parts than the problem needs |

**Decision: (b)**, the smallest change that removes the wait without adding load. One thing only: the relays' poll intervals stay as they are.

**Expected effect, a prediction to be checked by the rerun:**

- STOCK_RESERVED → PAYMENT_PENDING drops from about 225 ms on average to a few ms;
- end-to-end p50 drops by roughly 200 ms at every level;
- request latency and resource use unchanged.

If the rerun does not show this, the report says so.
