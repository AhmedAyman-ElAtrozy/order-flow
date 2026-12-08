# 0009. Callbacks are verified with HMAC over the raw body, before parsing

- **Status:** accepted
- **Decision log:** [ADR-038](../decisions.md), [ADR-041](../decisions.md); rule 12.

## Context

A payment callback can confirm an order, so a forged one is a free order. Verifying after JSON parsing is fragile: re-serialised JSON is not the bytes that were signed, and the parser runs on attacker input.

## Decision

- **Read the raw bytes** (with a size cap).
- **Check `X-OF-Timestamp`** within 5 minutes in both directions.
- **Compute `HMAC-SHA256(secret, timestamp + "." + rawBody)`** and compare it with `X-OF-Signature` in constant time (`hmac.Equal`).
- **Only then parse**, insert into `callback_inbox` (dedupe by `providerEventId`) and apply.
- **Every rejection** is the same 401 body, and nothing is stored.

## Consequences

- **Good:** a forged, stale or altered callback changes nothing, and the comparison leaks no timing. The callback route is not exposed through the gateway (404).
- **Cost:**
  - the two services share a static secret; rotation has no overlap window (known limitation, runbook section 6);
  - a callback signed with the old secret during a rotation becomes DEAD, and reconciliation settles its order.

## Links

- **Code:** [internal/callback/callback.go](../../services/order-orchestrator/internal/callback/callback.go) (`hmac.Equal`).
- **Tests:**
  - `TestSignatureIsCheckedBeforeParsing`, `TestUnverifiedCallbacksAre401AndChangeNothing` and `TestLogsNeverContainTheSignatureOrARejectedBody` ([callback_test.go](../../services/order-orchestrator/internal/callback/callback_test.go));
  - security attacks D1a-D1g ([docs/security/results.md](../security/results.md)).
