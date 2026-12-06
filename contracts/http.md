# HTTP contracts

Three HTTP surfaces:

1. **Public API** on the gateway (`api-identity`), the only published port (rule 17).
2. **Gateway to Order Orchestrator**, internal.
3. **Orchestrator to Payment Adapter**, plus the **signed callback** from the adapter back to the Orchestrator, internal.

Values marked *proposed* may change. Changes are recorded in `docs/decisions.md`.

## Conventions (all surfaces)

- Bodies are UTF-8 JSON, `Content-Type: application/json`. Field names are camelCase.
- IDs are UUIDs. Timestamps are ISO-8601 UTC ending in `Z`. Money is integer minor units plus an ISO-4217 `currency`.
- `X-Correlation-Id`: the gateway **always generates** a new UUID per incoming request and ignores any value the client sends. It is forwarded on every internal call, returned on every response, put into every Kafka envelope, and logged on every line.

## Error format

Every non-2xx public response has this body. Nothing else is ever returned: no stack traces, and upstream text never for 5xx or for non-orchestrator upstreams; the Orchestrator's 4xx `error` code and `message` are relayed (rebuilt as exactly these three fields, with the gateway's correlationId).

```json
{
  "error": "VALIDATION_FAILED",
  "message": "items[0].quantity must be an integer between 1 and 1000",
  "correlationId": "c0a8f1e2-4b3d-4c5e-8f6a-7b9c0d1e2f30"
}
```

**Public gateway status codes are only:** `400, 401, 403, 404, 409, 429, 500, 503`.

| Status | `error` | When |
|---|---|---|
| 400 | `VALIDATION_FAILED` | Body or params fail validation (unknown fields included: `forbidNonWhitelisted`). Duplicate SKU in one order |
| 400 | `IDEMPOTENCY_KEY_MISSING` | `POST /orders` without a valid `Idempotency-Key` |
| 401 | `UNAUTHENTICATED` | Missing, invalid or expired token. Also wrong login credentials (`INVALID_CREDENTIALS`) |
| 403 | `FORBIDDEN` | Valid token, but the role may not call this endpoint |
| 404 | `NOT_FOUND` | No such order, **or the order belongs to another customer** (rule 16: never reveal that it exists) |
| 409 | `IDEMPOTENCY_KEY_REUSED` | Same `Idempotency-Key` as an earlier order, with a different payload |
| 409 | `INVALID_STATE` | The action is not allowed in the order's current state |
| 429 | `RATE_LIMITED` | Rate limit hit. Includes a `Retry-After` header (seconds) |
| 500 | `INTERNAL` | Unexpected internal error (a bug). Generic message `"internal error"`. Details are only in the server log, under the correlationId |
| 503 | `UPSTREAM_UNAVAILABLE` | A dependency is unavailable or timed out (Orchestrator down, 3 s gateway timeout, database unreachable) |

500 and 503 are different on purpose. 503 means "temporary, retry later". 500 means "this is a bug, retrying will not help".

## 1. Public API (gateway)

### Roles and JWT

Token: RS256 JWT, `Authorization: Bearer <token>`, header `{"alg":"RS256","typ":"JWT"}`. Claims:

| Claim | Value |
|---|---|
| `sub` | user id, UUID, which is the `customerId` for customers |
| `role` | `customer` \| `support` \| `ops_admin` |
| `iss` | `orderflow-api-identity` (the gateway). Env `JWT_ISSUER` on both sides; the defaults match |
| `aud` | `orderflow`. Env `JWT_AUDIENCE` on both sides. A verifier accepts a string or an array that contains it |
| `iat`, `exp` | NumericDate seconds. `exp = iat + 900` |

Lifetime 900 s (*proposed*). Verifiers accept only `alg` exactly `RS256` (never `none` or `HS256`), check the signature before reading claims, and allow 30 s clock skew on `exp`, `nbf` and `iat`. Every rejection returns the same `401 UNAUTHENTICATED` body. The role is read **only** from the token, never from the body (rule 16).

| Endpoint | customer | support | ops_admin |
|---|---|---|---|
| `POST /auth/login` | anonymous | anonymous | anonymous |
| `POST /orders` | yes | 403 | 403 |
| `GET /orders/{id}` | own orders only (others: 404) | any order | any order |
| `GET /orders/{id}/history` | own orders only (others: 404) | any order | any order |
| `POST /orders/{id}/cancel` | own orders only (reason `CUSTOMER`) | 403 | any order (reason `OPS`) |
| `GET /admin/exceptions` | 403 | yes | yes |
| `POST /admin/orders/{id}/reconcile` | 403 | 403 | yes |

### `POST /auth/login`

Request:

```json
{ "username": "alice", "password": "synthetic-password" }
```

`200`:

```json
{ "accessToken": "<jwt>", "tokenType": "Bearer", "expiresIn": 900 }
```

Errors: `400` (missing fields), `401 INVALID_CREDENTIALS` (the same response whether the user is unknown or the password is wrong), `429`, `500`, `503`.

### `POST /orders`

Headers: `Authorization`, `Idempotency-Key` (required, 1 to 128 chars, `^[A-Za-z0-9_-]+$`).

Request:

```json
{
  "items": [
    { "sku": "SKU-KEYBOARD-01", "quantity": 2, "unitPriceMinor": 125000 },
    { "sku": "SKU-MOUSE-02", "quantity": 1, "unitPriceMinor": 45000 }
  ],
  "currency": "EGP"
}
```

| Field | Rule |
|---|---|
| `items` | 1 to 50 lines, SKUs unique within the order |
| `items[].sku` | `^[A-Z0-9][A-Z0-9-]{1,63}$` |
| `items[].quantity` | integer 1 to 1000 |
| `items[].unitPriceMinor` | integer >= 1. **Client-sent, simulation only** (no catalog service; see docs/decisions.md) |
| `currency` | ISO-4217, `^[A-Z]{3}$` |

The Orchestrator computes `totalMinor = sum(quantity * unitPriceMinor)`. `customerId` comes from the token, never from the body.

`201 Created`, header `Location: /orders/{orderId}`, body = [Order](#order-object) (status `PENDING`).

**Idempotency** (rule 10): the key is unique per customer (`UNIQUE(customer_id, idem_key)`). The request hash is SHA-256 of a canonical form of the body: compact JSON with keys sorted, `{"currency":...,"items":[{"quantity":...,"sku":...,"unitPriceMinor":...}]}`, with **`items` sorted by `sku`**. SKUs are unique within an order, so the same lines sent in a different order count as the same payload (a replay, not a 409).

| Same key, ... | Response |
|---|---|
| same hash | The **original** response: `201` and the order exactly as it was when created (status `PENDING`, `updatedAt` = `createdAt`, even if the order has moved on since; use `GET /orders/{id}` for the current state). No new order |
| different hash | `409 IDEMPOTENCY_KEY_REUSED` |

Errors: `400`, `401`, `403`, `409`, `429`, `500`, `503`.

### Order object

Returned by `POST /orders`, `GET /orders/{id}` and the cancel endpoint.

```json
{
  "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
  "customerId": "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01",
  "status": "PENDING",
  "statusReason": null,
  "cancelRequested": false,
  "items": [
    { "sku": "SKU-KEYBOARD-01", "quantity": 2, "unitPriceMinor": 125000 },
    { "sku": "SKU-MOUSE-02", "quantity": 1, "unitPriceMinor": 45000 }
  ],
  "totalMinor": 295000,
  "currency": "EGP",
  "createdAt": "2026-11-22T10:15:30.123Z",
  "updatedAt": "2026-11-22T10:15:30.123Z"
}
```

| Field | Rule |
|---|---|
| `status` | `PENDING`, `STOCK_RESERVED`, `REJECTED_OUT_OF_STOCK`, `PAYMENT_PENDING`, `PAYMENT_UNKNOWN`, `CONFIRMED`, `CANCELLED` |
| `statusReason` | `null`, or the reason for an end state: a cancel reason (`CUSTOMER`, `EXPIRED`, `PAYMENT_FAILED`, `OPS`) or a rejection reason (`OUT_OF_STOCK`, `UNKNOWN_SKU`, `INVALID_QUANTITY`) |
| `cancelRequested` | `true` while a cancel is deferred because the payment outcome is not known yet |

### `GET /orders/{id}`

`200` [Order](#order-object). Errors: `401`, `404`, `429`, `500`, `503`. The gateway may serve it from a 2-second Redis cache that re-checks the owner (rule 15).

### `GET /orders/{id}/history`

`200`:

```json
{
  "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
  "entries": [
    { "occurredAt": "2026-11-22T10:15:30.123Z", "fromStatus": null, "toStatus": "PENDING", "reason": null, "trigger": "OrderCreated" },
    { "occurredAt": "2026-11-22T10:15:31.020Z", "fromStatus": "PENDING", "toStatus": "STOCK_RESERVED", "reason": null, "trigger": "InventoryReserved" }
  ]
}
```

`entries` are oldest first. `trigger` is the domain event that caused the entry: `OrderCreated` (first entry, `fromStatus` null), `InventoryReserved`, `InventoryRejected`, `PaymentInitiated`, `PaymentConfirmed`, `PaymentFailed`, `PaymentTimedOut`, `CancelRequested`, `ExpiryElapsed`, `InventoryReleased`. A deferred cancel is an entry with `fromStatus` = `toStatus` and trigger `CancelRequested`. `InventoryReleased` is also `fromStatus` = `toStatus` = `CANCELLED` (history entry only, contracts/events.md), with the cancel reason; it is written once, when Inventory confirms the stock went back. Errors: `401`, `404`, `429`, `500`, `503`.

### `POST /orders/{id}/cancel`

No body. The reason comes from the role: `customer` → `CUSTOMER`, `ops_admin` → `OPS`.

| Current status | Response |
|---|---|
| `PENDING`, `STOCK_RESERVED` | `200` [Order](#order-object) with `status: "CANCELLED"`. The state change and OrderCancelled are written in one transaction |
| `PAYMENT_PENDING`, `PAYMENT_UNKNOWN` | `202 Accepted`, body `{ "orderId": "...", "status": "PAYMENT_UNKNOWN", "cancelRequested": true }`. **Deferred, not executed** (rule 13): a charge may still succeed. Repeating the call returns 202 again |
| `CONFIRMED`, `CANCELLED`, `REJECTED_OUT_OF_STOCK` | `409 INVALID_STATE` |

When a deferred payment resolves (*proposed*, confirmed in Task 04/05): if the outcome is FAILED, the order becomes `CANCELLED` with reason `PAYMENT_FAILED` and stock is released. If it is CONFIRMED, the order becomes `CONFIRMED`, the cancel is **not** executed, and the order shows up in `/admin/exceptions` (refunds are out of scope).

Errors: `401`, `403`, `404`, `409`, `429`, `500`, `503`.

### `GET /admin/exceptions`

Orders that need a human: status `PAYMENT_UNKNOWN`, or `cancelRequested = true`, or a deferred cancel that ended `CONFIRMED`. Query: `limit` (1 to 100, default 50).

`200`:

```json
{
  "items": [
    {
      "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
      "status": "PAYMENT_UNKNOWN",
      "cancelRequested": true,
      "attemptId": "5e8a2c4f-7b1d-4f3a-9c6e-0d2b4f6a8c10",
      "since": "2026-11-22T10:15:35.000Z",
      "kind": "PAYMENT_UNKNOWN"
    }
  ]
}
```

`kind`: `PAYMENT_UNKNOWN` | `CANCEL_DEFERRED` | `CANCEL_AFTER_CHARGE` | `ADAPTER_REJECTED` | `CALLBACK_CONTRADICTION`. Errors: `400`, `401`, `403`, `429`, `500`, `503`.

| `kind` | Listed while | `since` |
|---|---|---|
| `PAYMENT_UNKNOWN` | status is `PAYMENT_UNKNOWN` | the last `PaymentTimedOut` history entry |
| `CANCEL_DEFERRED` | `cancelRequested` and status `PAYMENT_PENDING` / `PAYMENT_UNKNOWN` | the first `CancelRequested` history entry |
| `CANCEL_AFTER_CHARGE` | a deferred cancel ended `CONFIRMED` (refunds are out of scope) | the `PaymentConfirmed` history entry |
| `ADAPTER_REJECTED` | the payment adapter answered `4xx` to the Orchestrator (a bug or a misconfiguration, never a decline) and the order still waits on the payment | when it was recorded |
| `CALLBACK_CONTRADICTION` | a signed callback reported the opposite of a final payment outcome; nothing was changed | when it was recorded |

An order with several reasons appears once per `kind`. Items are newest first (by `since`). `attemptId` is `null` when the order has no payment attempt.

### `POST /admin/orders/{id}/reconcile`

No body. Runs reconciliation for this order now: `GET /payments/{attemptId}` on the adapter (never charges), then applies the outcome.

`200`:

```json
{ "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14", "status": "CONFIRMED", "paymentStatus": "CONFIRMED" }
```

`paymentStatus`: `PENDING` | `CONFIRMED` | `FAILED` | `NOT_FOUND`. Errors: `401`, `403`, `404`, `409 INVALID_STATE` (the order is not `PAYMENT_PENDING` or `PAYMENT_UNKNOWN`), `429`, `500`, `503` (adapter unavailable).

## 2. Gateway to Order Orchestrator (internal)

- Base URL `http://order-orchestrator:8080` (*proposed*), reachable on the compose network only.
- **Same paths, bodies and status codes** as the public API above (except `/auth/login`, which the gateway handles itself).
- The gateway forwards `Authorization` (the original JWT), `Idempotency-Key` and `X-Correlation-Id`. The Orchestrator **re-verifies the JWT itself** (RS256, rule 16) and derives `customerId` and role from it.
- Gateway client timeout is 3 s. A timeout or connection error becomes `503 UPSTREAM_UNAVAILABLE`. An Orchestrator `500` stays `500` with the generic body. Upstream text is relayed never for 5xx or for non-orchestrator upstreams; for an Orchestrator 4xx, its `error` code and `message` are relayed.

## Metrics (internal, every service)

Each service serves Prometheus metrics in the text exposition format on its **own internal listener**, never on its API port. The gateway's public port has no `/metrics` (rule 17). The default bind address is `127.0.0.1` (`METRICS_HOST`; Inventory `INVENTORY_METRICS_HOST`).

| Service | Default listener | Path |
|---|---|---|
| api-identity | `127.0.0.1:9101` (`METRICS_PORT`) | `GET /metrics` |
| order-orchestrator | `127.0.0.1:9102` (`METRICS_PORT`) | `GET /metrics` |
| inventory | `127.0.0.1:9103` (`INVENTORY_METRICS_PORT`, the actuator's management port; health is there too) | `GET /actuator/prometheus` |
| payment-adapter | `127.0.0.1:9104` (`METRICS_PORT`) | `GET /metrics` |

Label values are bounded: a route template, a method, a status class, an outcome. Never an orderId, attemptId, userId or SKU (Task 27, ADR-043).

## 3. Orchestrator to Payment Adapter (internal)

- Base URL `http://payment-adapter:8080` (*proposed*). Every request carries `X-Service-Token: <shared secret from env>` and `X-Correlation-Id`. Wrong or missing token → `401`.
- Client timeout 3 s. **A timeout means UNKNOWN, never FAILED** (rule 11).

### `POST /payments`

The Orchestrator writes `payment_attempts` (status `INITIATING`) **before** this call and reuses the same `attemptId` on every retry.

Request:

```json
{
  "attemptId": "5e8a2c4f-7b1d-4f3a-9c6e-0d2b4f6a8c10",
  "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
  "amountMinor": 295000,
  "currency": "EGP",
  "callbackUrl": "http://order-orchestrator:8080/internal/payment-callbacks"
}
```

`200`:

```json
{ "attemptId": "5e8a2c4f-7b1d-4f3a-9c6e-0d2b4f6a8c10", "status": "PENDING" }
```

`status`: `PENDING` (the outcome arrives by callback) | `CONFIRMED` | `FAILED`.

Idempotent by `attemptId`: repeating the same request returns the current state of the existing payment and **never charges twice**. The same `attemptId` with a different `orderId`, `amountMinor` or `currency` → `409`. Other errors: `400`, `401`, `5xx` (the Orchestrator treats 5xx and timeouts as UNKNOWN).

How the adapter picks an outcome is defined in [Payment scenarios](#payment-scenarios-simulated-provider) below.

### Payment scenarios (simulated provider)

The adapter is a simulation. Each **new** `attemptId` runs exactly one scenario, chosen deterministically (same inputs, same scenario), in this order:

1. an **override** registered for the `orderId` through the test API below (only when the adapter runs with `PAYMENT_ENABLE_TEST_API=true`);
2. the **last two digits of `amountMinor`**:

   | Last two digits | Scenario |
   |---|---|
   | 00 to 89 | `SUCCESS` |
   | 90 | `FAIL` |
   | 91 | `DELAYED_SUCCESS` |
   | 92 | `DELAYED_FAIL` |
   | 93 | `TIMEOUT_CHARGED` |
   | 94 | `TIMEOUT_NOT_CHARGED` |
   | 95 | `ERROR_THEN_SUCCESS` |
   | 96 to 99 | the default below |

   `TIMEOUT_FAILED` has no amount rule; it is reachable only through an override (Task 23).

3. env `PAYMENT_DEFAULT_SCENARIO` (default `SUCCESS`).

A repeated `POST` for an existing `attemptId` never runs a scenario again: it returns the stored state.

| Scenario | `POST /payments` answer | Money |
|---|---|---|
| `SUCCESS` | `200 { status: "CONFIRMED" }` | charged once, in the same transaction that sets CONFIRMED |
| `FAIL` | `200 { status: "FAILED" }` | not charged |
| `DELAYED_SUCCESS` | `200 { status: "PENDING" }`; later CONFIRMED (callback from Task 21, visible through `GET` before that) | charged once when it becomes CONFIRMED |
| `DELAYED_FAIL` | `200 { status: "PENDING" }`; later FAILED | not charged |
| `TIMEOUT_CHARGED` | `200 { status: "CONFIRMED" }`, but only after `PAYMENT_TIMEOUT_DELAY_MS` (default 5 s, longer than the 3 s client timeout) | charged once **before** the slow answer: "money moved, response lost" |
| `TIMEOUT_NOT_CHARGED` | first `POST` for the `attemptId`: no answer for `PAYMENT_TIMEOUT_DELAY_MS`, then `503`; **nothing is created** (`GET` → `404`). Later `POST`s with the same `attemptId` behave as `SUCCESS` | not charged on the first try |
| `ERROR_THEN_SUCCESS` | first `POST` for the `attemptId`: `500`, **nothing is created** (`GET` → `404`). Later `POST`s behave as `SUCCESS` | not charged on the first try |
| `TIMEOUT_FAILED` | the payment is created `FAILED`, but the answer (`200 { status: "FAILED" }`) is held for `PAYMENT_TIMEOUT_DELAY_MS`: the Orchestrator sees UNKNOWN and only `GET` reveals the decline | not charged |

`DELAYED_*` outcomes are applied after `PAYMENT_DELAYED_OUTCOME_MS` (default 3 s) by a durable worker: the due time is stored on the payment row, so an adapter restart does not lose it.

Adapter error bodies have the same shape as the public ones: `{ "error", "message", "correlationId" }`. Codes: `400 VALIDATION_FAILED`, `401 UNAUTHENTICATED`, `404 NOT_FOUND`, `409 ATTEMPT_CONFLICT`, `500 INTERNAL`, `503 UPSTREAM_UNAVAILABLE`. `POST /payments` accepts exactly the five request fields (unknown fields → `400`) and only `currency: "EGP"`. `callbackUrl` must be on an origin listed in the adapter's `PAYMENT_CALLBACK_ALLOWED_ORIGINS` (`scheme://host:port`, default `http://order-orchestrator:8080`) and carry no `user:password`; anything else → `400 VALIDATION_FAILED` and nothing is created (Task 25, ADR-041).

#### Test API: `PUT /admin/scenarios/{orderId}` (adapter, test only)

Exists only when the adapter runs with `PAYMENT_ENABLE_TEST_API=true` (default `false`); otherwise it is `404` like any unknown path. `X-Service-Token` is required as on every adapter route.

Request: `{ "scenario": "DELAYED_SUCCESS", "delayMs": 3000 }`. `scenario` is one of the eight names above; `delayMs` (optional, 0 to 600000) replaces `PAYMENT_DELAYED_OUTCOME_MS` or `PAYMENT_TIMEOUT_DELAY_MS` for this order. `200`: `{ "orderId": "...", "scenario": "DELAYED_SUCCESS", "delayMs": 3000 }` (`delayMs` is `null` when not given). `DELETE /admin/scenarios/{orderId}` removes it: `204`, or `404` if there is none. An override only affects payments created after it is set.

### `GET /payments/{attemptId}`

Never charges. `200`:

```json
{
  "attemptId": "5e8a2c4f-7b1d-4f3a-9c6e-0d2b4f6a8c10",
  "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
  "status": "CONFIRMED",
  "amountMinor": 295000,
  "currency": "EGP",
  "updatedAt": "2026-11-22T10:15:36.500Z"
}
```

`404`: no payment was ever created for this `attemptId` (the POST never arrived). The Orchestrator may then safely `POST /payments` again with the same `attemptId`. Other errors: `401`, `5xx`.

### Payment callback: `POST /internal/payment-callbacks` (adapter to Orchestrator)

Sent to the `callbackUrl` from the payment request. Internal only, never routed through the gateway.

Headers:

| Header | Value |
|---|---|
| `X-OF-Timestamp` | Unix time in **seconds**, decimal string, e.g. `1795342536` |
| `X-OF-Signature` | lowercase hex of `HMAC-SHA256(secret, timestamp + "." + rawBody)` |
| `X-Correlation-Id` | the correlationId from the payment request |

Body:

```json
{
  "providerEventId": "a4c6e8f0-2b4d-4f6a-8c0e-1a3c5e7f9b21",
  "attemptId": "5e8a2c4f-7b1d-4f3a-9c6e-0d2b4f6a8c10",
  "orderId": "7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
  "status": "CONFIRMED",
  "occurredAt": "2026-11-22T10:15:36.500Z"
}
```

`status`: `CONFIRMED` | `FAILED`. `providerEventId` is unique per callback event. A retry of the same callback reuses it, but is **signed again with a fresh timestamp**. Otherwise a callback retried after 5 minutes would always fail the skew check.

Verification order on the Orchestrator (rule 12):

1. Read the **raw body bytes**. Do not parse JSON yet.
2. Reject if `X-OF-Timestamp` is missing or more than **5 minutes** from server time → `401`.
3. Compute the HMAC over `timestamp + "." + rawBody` and compare it with `X-OF-Signature` in **constant time** → `401` on mismatch.
4. Parse and validate the JSON → `400` if malformed.
5. `INSERT INTO callback_inbox (provider_event_id, ...)`. If it already exists, it is a duplicate: respond `200` and do nothing else.

| Response | Meaning to the adapter |
|---|---|
| `200` | Accepted or duplicate. Stop retrying |
| `400` | Malformed. Do not retry |
| `401` | Bad signature or skew. Do not retry |
| `5xx` / timeout | Retry later with backoff, using the same `providerEventId` |

Response bodies (Task 21). `200`:

```json
{ "providerEventId": "a4c6e8f0-2b4d-4f6a-8c0e-1a3c5e7f9b21", "result": "APPLIED" }
```

`result`: `APPLIED` (the payment outcome was stored and the order moved), `DUPLICATE` (this `providerEventId` was already received: nothing done), `IGNORED` (recorded, but the attempt already had a final outcome: the same one, a stale callback, or the opposite one, a contradiction that is flagged for a human and never flips the order). Errors use the error format above: `400 VALIDATION_FAILED` (malformed JSON after a valid signature, a body over 64 KiB, an unknown `attemptId`, or an `orderId` that does not match the attempt), `401 UNAUTHENTICATED` (timestamp or signature), `503 UPSTREAM_UNAVAILABLE` (database unavailable: retry).

The timestamp must be decimal seconds (`^[0-9]{1,12}$`); the 5-minute window applies in both directions (past and future).

#### Adapter test API for callbacks (adapter, test only)

Only with `PAYMENT_ENABLE_TEST_API=true`, service token required:

- `GET /admin/callbacks?attemptId={attemptId}` → `200 { "items": [ { "providerEventId", "status": "PENDING" | "DELIVERED" | "DEAD", "tries", "lastStatus" } ] }`
- `POST /admin/callbacks/{providerEventId}/send` with `{ "mode": "duplicate" | "forged" | "stale", "staleSeconds": 360 }` sends the stored callback once more, outside the dispatcher: `duplicate` correctly signed, `forged` signed with a wrong secret, `stale` correctly signed with a timestamp `staleSeconds` in the past. → `200 { "status": <the receiver's HTTP status, 0 if unreachable> }`
