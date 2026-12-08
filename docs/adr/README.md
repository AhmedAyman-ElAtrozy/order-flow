# Architecture decision records (curated)

The key decisions of OrderFlow, one file each, in MADR style: status, context, decision, consequences, and links to the code and the tests that prove them.

[docs/decisions.md](../decisions.md) stays the **working log**: every decision as it was made (ADR-001 to ADR-053). Each curated record below cites the log entries it comes from.

| # | Decision | Log entries |
|---|---|---|
| [0001](0001-orchestration-over-choreography.md) | An orchestrator owns the order; services report facts | ADR-016, 032, 034 |
| [0002](0002-polyglot-services.md) | Four services, three languages, one contract | ADR-011, 015, 021, 026, 036 |
| [0003](0003-transactional-outbox-single-leader-relay.md) | Transactional outbox and a single-leader relay | ADR-020, 031, 044 |
| [0004](0004-inbox-and-idempotent-consumers.md) | Inbox first: every consumer is idempotent | ADR-028, 032, 038 |
| [0005](0005-offsets-after-database-commit.md) | Kafka offsets are committed only after the database commit | ADR-030, 032, 045 |
| [0006](0006-idempotent-intake.md) | Idempotent order intake | ADR-018 |
| [0007](0007-payments-over-http-not-kafka.md) | Payments over synchronous HTTP and signed callbacks, not Kafka | ADR-036, 037, 038 |
| [0008](0008-unknown-is-never-failed.md) | A payment timeout is UNKNOWN, never FAILED | ADR-037, 039 |
| [0009](0009-hmac-over-the-raw-body.md) | HMAC over the raw body, before parsing | ADR-038, 041 |
| [0010](0010-deferred-cancel.md) | Cancel is deferred while a payment may succeed | ADR-013, 033, 040 |
| [0011](0011-answer-once-reservation.md) | Atomic reservation, answered once, savepoint on rejection | ADR-027, 028 |
| [0012](0012-failure-policy-quarantine-and-dlq.md) | Failure policy: transient retries forever, permanent goes aside (quarantine, DLQ) | ADR-012, 045, 046, 047, 050 |
| [0013](0013-metrics-on-an-internal-port.md) | Metrics on an internal listener, never the public port | ADR-043, 052 |
| [0014](0014-retention-and-replay-safety.md) | Retention, and why a replay stays safe after pruning | ADR-048 |
| [0015](0015-simulated-payments-and-fictional-client.md) | The client is fictional and payments are simulated | ADR-009, 023, 036 |

The diagrams these records refer to are in [docs/diagrams/](../diagrams/) (Mermaid sources) and rendered in the [README](../../README.md).
