'use strict';

// ScenarioEngine: decides how a NEW payment behaves. Deterministic and reproducible:
// the same inputs always give the same scenario (no randomness, no clock). Order of
// precedence (contracts/http.md, "Payment scenarios"):
//
//   1. an override registered for the orderId through PUT /admin/scenarios/{orderId}
//      (test API, only when PAYMENT_ENABLE_TEST_API=true);
//   2. the last two digits of amountMinor (AMOUNT_RULE below);
//   3. PAYMENT_DEFAULT_SCENARIO (default SUCCESS).
//
// Only a new attemptId runs a scenario. A repeated POST for an existing attemptId
// returns the stored state and never runs a scenario again.

const SCENARIOS = Object.freeze([
  'SUCCESS',
  'FAIL',
  'DELAYED_SUCCESS',
  'DELAYED_FAIL',
  'TIMEOUT_CHARGED',
  'TIMEOUT_NOT_CHARGED',
  'ERROR_THEN_SUCCESS',
  // Task 23, override only (no amount rule): the decline is decided, but the answer
  // is held past the client's 3 s timeout, so the Orchestrator sees UNKNOWN and only
  // reconciliation learns the payment FAILED.
  'TIMEOUT_FAILED',
]);

// Last two digits of amountMinor. 00-89 is SUCCESS; amounts ending in 90-95 pick a
// fault, so a test (or a demo through the gateway) can choose an outcome by price.
const AMOUNT_RULE = Object.freeze({
  90: 'FAIL',
  91: 'DELAYED_SUCCESS',
  92: 'DELAYED_FAIL',
  93: 'TIMEOUT_CHARGED',
  94: 'TIMEOUT_NOT_CHARGED',
  95: 'ERROR_THEN_SUCCESS',
});

// byAmount returns the amount rule's scenario, or null for 96-99 (no rule: the
// configured default applies).
function byAmount(amountMinor) {
  const lastTwo = amountMinor % 100;
  if (lastTwo <= 89) return 'SUCCESS';
  return AMOUNT_RULE[lastTwo] || null;
}

// choose is pure: override (or null), amountMinor and the default in, a decision out.
// delayMs is the override's delay, or null to use the configured one.
function choose({ override, amountMinor, defaultScenario }) {
  if (override) return { scenario: override.scenario, delayMs: override.delayMs ?? null, source: 'override' };
  const fromAmount = byAmount(amountMinor);
  if (fromAmount) return { scenario: fromAmount, delayMs: null, source: 'amount' };
  return { scenario: defaultScenario, delayMs: null, source: 'default' };
}

// What a NEW payment row looks like for each scenario. firstTryFault: the first POST
// for the attemptId fails WITHOUT creating anything; the next POST is a plain SUCCESS.
const PLAN = Object.freeze({
  SUCCESS: { status: 'CONFIRMED', charge: true },
  FAIL: { status: 'FAILED', charge: false },
  DELAYED_SUCCESS: { status: 'PENDING', due: 'CONFIRMED' },
  DELAYED_FAIL: { status: 'PENDING', due: 'FAILED' },
  TIMEOUT_CHARGED: { status: 'CONFIRMED', charge: true, holdResponse: true },
  TIMEOUT_NOT_CHARGED: { firstTryFault: 'HANG' },
  ERROR_THEN_SUCCESS: { firstTryFault: 'ERROR_500' },
  TIMEOUT_FAILED: { status: 'FAILED', charge: false, holdResponse: true },
});

module.exports = { SCENARIOS, AMOUNT_RULE, PLAN, byAmount, choose };
