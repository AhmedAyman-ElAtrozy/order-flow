## What the numbers show

**Highest level that ran clean: 50 req/s.** At 50 req/s the gateway accepted 35.16 orders/s and 35.16 orders/s reached a final state. The end-to-end p95 was 509.2 ms, there were no non-2xx responses, and I1-I9 passed. This is the only throughput figure this report supports, and only for this laptop.

**The knee: 100 req/s.** k6 still achieved the target rate with no errors and no 429s, and every order reached a final state, with I1-I9 passing. Latency is what broke: the end-to-end p95 rose to 9425.8 ms, above the 2000 ms rule. Orders were accepted faster (71.15/s) than they became final (65.95/s) during the window, and the backlog drained after k6 stopped.

**Where the time goes** (`capacity-analysis/stages.json`, from `orders.order_history`):

- The time is in created -> STOCK_RESERVED. At 100 req/s that stage alone has a p95 of 9383.2 ms of the 9425.8 ms total.
- STOCK_RESERVED -> PAYMENT_PENDING (p95 20.6 ms) and PAYMENT_PENDING -> CONFIRMED (p95 42.5 ms) stay small at every level. The simulated payment path is not where it stops.

created -> STOCK_RESERVED covers this whole path: Orchestrator outbox -> relay -> Kafka -> Inventory consumer -> reservation -> Inventory outbox -> relay -> Kafka -> Orchestrator consumer.

**Which part of that path backs up at 100 req/s** (queue table):

- The Orchestrator outbox grows by 2.92 rows/s over the window.
- The Orchestrator's consumer of inventory events (`orchestrator-inventory`) lags by up to 444 records.
- The Inventory outbox stays flat (slope -0.02 rows/s), and the Inventory consumer lag peaks at 68.

**What is not the limit, as measured:**

- The Orchestrator's DB pool peaked at 6 of 10 connections.
- The Orchestrator used about half of one core on average (49.9%).
- The machine as a whole averaged 62.9% CPU, with a peak of 91%.

The measurements point at the Orchestrator's own event path, its outbox relay and its inventory-event consumer, falling behind at about 70 orders/s.

The relay publishes one row at a time and waits for the broker's ack (rule 7, by design), so its rate is bounded by the round trip to Kafka. This report did not time the relay and the consumer separately. Which of the two is the first limit is an inference from the queue data, not a measurement. Nothing here suggests changing rule 7.

**The bursts** (1000 orders, 200 users x 5 creates, three runs):

- No errors and no 429s in any run, and all 1000 orders reached a final state each time. I1-I9 passed in all three runs.
- The gateway accepted the burst in 4.22-4.53 s (220.75-236.97 orders/s). The last order was final 12.48-13.82 s after the first create (72.36-80.13 orders/s end to end). The end-to-end p95 was 8117.8-9482.5 ms.
- The burst shows the same shape as the knee: intake is fast, and the queue builds up in created -> STOCK_RESERVED. The Orchestrator outbox peaked at 308-466 unpublished rows, with the oldest row 2.32-3.04 s old.

## Conditions to keep in mind

- **One laptop:** the four services, Postgres, Kafka (one broker), Redis and the k6 load generator all shared it. Payments were simulated (scenario SUCCESS). The numbers are this machine's, not a capacity of OrderFlow.
- **Not run: L200 and L400.** The climb stopped at the knee (100 req/s), as decided before the run. They were not refused; they were simply not started.
- **One run per level:** each level ran once, so there is no spread and no confidence interval. A second run at 50 or 100 req/s could land differently.
- **Memory:** the floor for these runs was 1000 MB, lowered for this task only (the usual floor is 2500 MB). At 100 req/s, and in burst 2, free memory fell under 2500 MB ("ran below the usual floor"). Memory pressure may have added latency there.
- **Empty stack at the start:** after the disk reset (`docker compose down -v`, then the VM disk was compacted), the climb started on empty Postgres, Kafka and Redis. The harness does not reset them between levels: each level restarts the four services and uses its own SKUs, but tables and topics keep the earlier levels' data. The 12-14 attempt instead started on five days of accumulated data, which may be part of why its L100 p95 (19,447.8 ms) was higher.
- **Docker VM CPU reads 0 in every run.** The sampler did not find the Docker VM process on this machine, so that column is **not a measurement**. Postgres and Kafka CPU is therefore not shown.
- **Disk:** Docker's data disk is on C:. Every run started with more than 9 GB free on C: (the guard refuses a run under 2 GB). The "Disk per run" table has the numbers.

## Earlier attempts, and why the old L5 log said "1 measured run(s)"

- **Attempt 1 (2500 MB floor):** refused at every level; see `capacity-attempt1-refused-2500/`.
- **Attempt 2 (2026-12-14, 1000 MB floor, old validator):** kept in `capacity-attempt2-floor1000/`.
  - Its **L5 run 1 has no result: it was a harness crash.** `perf.ps1` died at the scrub-summary step with the PowerShell console-title error (0xE9, `SetConsoleWindowTitle`) and wrote a level file with no status.
  - The driver printed that missing status as "run1: undefined", and the checker counted only run 2. That is why its log said "1 measured run(s)".
  - `perf.ps1` now catches such a crash and writes "no result: harness error ...", and the driver prints "no result", never "undefined".
  - Its **L50 run 1 completed, and I1-I9 passed.** Its invariant validation took about 50 min because of the tooling (one `node` process per 100 envelopes). I3 now validates all of a run's envelopes in one process: the 15,984 envelopes of this L50 took seconds.
