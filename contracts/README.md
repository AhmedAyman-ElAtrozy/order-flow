# OrderFlow contracts

This folder is the **source of truth** for every name that crosses a service boundary. If code and this folder disagree, the code is wrong.

| File | What it defines |
|---|---|
| [topics.md](topics.md) | Kafka topics, key, partitions, who produces and consumes, DLQ rules |
| [events.md](events.md) | Envelope fields, correlationId vs causationId, versioning, the unknown-type rule, every event and its `data` |
| [http.md](http.md) | Public gateway API, gateway to Orchestrator, Orchestrator to Payment Adapter, signed payment callback, error format |
| [schemas/envelope.schema.json](schemas/envelope.schema.json) | JSON Schema (draft 2020-12) of the envelope |
| [schemas/common.schema.json](schemas/common.schema.json) | Shared definitions: Uuid, UtcTimestamp, Sku, Quantity, Currency, MinorAmount, OrderStatus, Item |
| [schemas/events/](schemas/events/) | One schema per event type and version, e.g. `order-created.v1.schema.json` |
| [samples/valid/](samples/valid/) | Events that must pass (or be skipped as unknown) |
| [samples/invalid/](samples/invalid/) | Events that must be rejected. The filename says which rule each one breaks |

## Validate

```powershell
.\scripts\dev.ps1 contracts
```

This runs `scripts/validate-contracts.mjs` (ajv, pinned in `scripts/package.json`). It exits non-zero if a valid sample fails, an invalid sample passes, or an event type has no valid sample.

## Changing a contract

1. Change the schema and the matching `.md` file **in the same commit**, together with every producer and consumer it affects.
2. Add or update samples: at least one valid sample per event type, and one invalid sample per rule you add.
3. Run `.\scripts\dev.ps1 contracts`.
4. A breaking change to an event (field removed, renamed, retyped, or made required) needs a **new version**: add `<name>.v2.schema.json` and keep v1 while consumers migrate. See [events.md](events.md#versioning).
5. Record the decision in `docs/decisions.md`.

Naming: JSON fields are camelCase, database columns are snake_case, event types are PascalCase past tense, enum values are UPPER_SNAKE_CASE.
