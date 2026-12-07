# Invalid attempt (kept for transparency, not used in any report)

The first 5 req/s run (2026-12-07) started the Orchestrator with the harness default
`PAYMENT_INITIATOR_ENABLED=false` (scripts/lib/services.ps1), so no payment was initiated:
all 561 orders of the level stopped at STOCK_RESERVED (L05.json: `idle.openOrders` 561,
`endToEnd.final` 0). The invariant step then failed on a second harness bug (I3 passed every
event file on one command line). Both were fixed in their own commits and the level was rerun.

A third harness bug showed in its k6 data: the script read `id` instead of `orderId` from the create response, so every GET and history request went to `/orders/undefined` (L05-k6.json: get 117 errors, history 49 errors). Fixed in `54a9624`.
