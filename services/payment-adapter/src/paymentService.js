'use strict';

const { createHash } = require('node:crypto');
const { inTx } = require('./db');
const { choose, PLAN } = require('./scenarios/scenarioEngine');
const metrics = require('./metrics');

// requestHash covers exactly the fields whose change makes a repeated attemptId a
// conflict (contracts/http.md: orderId, amountMinor, currency). Fixed key order, so
// the same request always gives the same hash. callbackUrl is not part of it.
function requestHash({ orderId, amountMinor, currency }) {
  return createHash('sha256').update(JSON.stringify({ amountMinor, currency, orderId })).digest('hex');
}

const SELECT_PAYMENT = `
  SELECT attempt_id, order_id, amount_minor, currency, request_hash, status, scenario, updated_at
    FROM payments.payments WHERE attempt_id = $1`;

function toContract(row) {
  return {
    attemptId: row.attempt_id,
    orderId: row.order_id,
    status: row.status,
    amountMinor: Number(row.amount_minor),
    currency: row.currency,
    updatedAt: row.updated_at.toISOString(),
  };
}

// existingAnswer: a repeated POST returns the CURRENT state of the existing payment
// (never a second payment, never a second charge), or 409 if the money fields differ.
function existingAnswer(row, hash) {
  if (row.request_hash !== hash) return { kind: 'conflict' };
  return { kind: 'ok', status: row.status, replay: true };
}

class PaymentService {
  constructor({ pool, config, logger }) {
    this.pool = pool;
    this.config = config;
    this.logger = logger;
  }

  // create handles POST /payments for an already validated request. It returns one of
  //   { kind: 'ok', status, holdMs? }        -> 200 { attemptId, status } (after holdMs)
  //   { kind: 'conflict' }                   -> 409
  //   { kind: 'fault', fault, holdMs? }      -> first-try fault: 500, or hang then 503
  //
  // Idempotency without SELECT-then-INSERT races: the payment row is created with
  // INSERT ... ON CONFLICT (attempt_id) DO NOTHING. Postgres makes a concurrent insert
  // of the same attemptId wait for the first transaction; when that commits, the
  // waiter inserts nothing and reads the committed row. The charge row is written
  // only by the transaction whose INSERT returned a row, so 20 concurrent identical
  // POSTs give one payment and at most one charge.
  async create(req, log) {
    const hash = requestHash(req);
    const pre = await this.pool.query(SELECT_PAYMENT, [req.attemptId]);
    if (pre.rowCount === 1) return existingAnswer(pre.rows[0], hash);

    const override = this.config.enableTestApi ? await this.findOverride(req.orderId) : null;
    const decision = choose({ override, amountMinor: req.amountMinor, defaultScenario: this.config.defaultScenario });
    let plan = PLAN[decision.scenario];
    log.info(
      { event: 'scenario_chosen', attemptId: req.attemptId, scenario: decision.scenario, source: decision.source },
      'payment scenario chosen',
    );

    if (plan.firstTryFault) {
      // The marker is the ONLY write of a faulty first try: no payment, no charge,
      // so GET says 404 and a re-POST with the same attemptId starts fresh.
      const marked = await this.pool.query(
        `INSERT INTO payments.first_try_faults (attempt_id, scenario) VALUES ($1, $2)
         ON CONFLICT (attempt_id) DO NOTHING RETURNING attempt_id`,
        [req.attemptId, decision.scenario],
      );
      if (marked.rowCount === 1) {
        const holdMs = plan.firstTryFault === 'HANG' ? (decision.delayMs ?? this.config.timeoutDelayMs) : 0;
        return { kind: 'fault', fault: plan.firstTryFault, holdMs };
      }
      plan = PLAN.SUCCESS; // second and later tries of a first-try-fault scenario succeed
    }

    const dueMs = plan.due ? (decision.delayMs ?? this.config.delayedOutcomeMs) : null;
    const created = await inTx(this.pool, async (tx) => {
      const ins = await tx.query(
        `INSERT INTO payments.payments
           (attempt_id, order_id, amount_minor, currency, request_hash, status, scenario, callback_url, correlation_id,
            due_at, due_status)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9,
                 CASE WHEN $10::bigint IS NULL THEN NULL ELSE now() + $10::bigint * interval '1 millisecond' END, $11)
         ON CONFLICT (attempt_id) DO NOTHING
         RETURNING status`,
        [
          req.attemptId,
          req.orderId,
          req.amountMinor,
          req.currency,
          hash,
          plan.status,
          decision.scenario,
          req.callbackUrl,
          req.correlationId,
          dueMs,
          plan.due ?? null,
        ],
      );
      if (ins.rowCount === 0) return null; // a concurrent request created it first
      if (plan.charge) {
        // Same transaction as status CONFIRMED: money moved <=> the payment is CONFIRMED.
        await tx.query(
          'INSERT INTO payments.charges (attempt_id, amount_minor, currency) VALUES ($1, $2, $3)',
          [req.attemptId, req.amountMinor, req.currency],
        );
      }
      return ins.rows[0].status;
    });

    if (created === null) {
      const row = await this.pool.query(SELECT_PAYMENT, [req.attemptId]);
      return existingAnswer(row.rows[0], hash);
    }
    log.info({ event: 'payment_created', attemptId: req.attemptId, status: created, charged: !!plan.charge }, 'payment created');
    // counted after the commit, so a rolled-back transaction never counts
    metrics.paymentsCreated.inc({ scenario: decision.scenario });
    if (plan.charge) metrics.charges.inc();
    const holdMs = plan.holdResponse ? (decision.delayMs ?? this.config.timeoutDelayMs) : 0;
    return { kind: 'ok', status: created, holdMs };
  }

  // get never creates or changes anything: one SELECT.
  async get(attemptId) {
    const r = await this.pool.query(SELECT_PAYMENT, [attemptId]);
    return r.rowCount === 1 ? toContract(r.rows[0]) : null;
  }

  async findOverride(orderId) {
    const r = await this.pool.query('SELECT scenario, delay_ms FROM payments.scenario_overrides WHERE order_id = $1', [orderId]);
    return r.rowCount === 1 ? { scenario: r.rows[0].scenario, delayMs: r.rows[0].delay_ms } : null;
  }

  async putOverride(orderId, scenario, delayMs) {
    await this.pool.query(
      `INSERT INTO payments.scenario_overrides (order_id, scenario, delay_ms) VALUES ($1, $2, $3)
       ON CONFLICT (order_id) DO UPDATE SET scenario = EXCLUDED.scenario, delay_ms = EXCLUDED.delay_ms, created_at = now()`,
      [orderId, scenario, delayMs],
    );
  }

  // Test API: how many payment rows and charge rows exist for an attempt.
  async chargesOf(attemptId) {
    const r = await this.pool.query(
      `SELECT (SELECT count(*) FROM payments.payments WHERE attempt_id = $1)::int AS payments,
              (SELECT count(*) FROM payments.charges WHERE attempt_id = $1)::int AS charges`,
      [attemptId],
    );
    return r.rows[0];
  }

  // Test API: the callbacks of an attempt (the Go tests cannot read this schema).
  async listCallbacks(attemptId) {
    const r = await this.pool.query(
      `SELECT provider_event_id, status, tries, last_status FROM payments.callbacks WHERE attempt_id = $1`,
      [attemptId],
    );
    return r.rows.map((x) => ({ providerEventId: x.provider_event_id, status: x.status, tries: x.tries, lastStatus: x.last_status }));
  }

  async getCallback(providerEventId) {
    const r = await this.pool.query(
      'SELECT provider_event_id, callback_url, correlation_id, body FROM payments.callbacks WHERE provider_event_id = $1',
      [providerEventId],
    );
    return r.rowCount === 1 ? r.rows[0] : null;
  }

  async deleteOverride(orderId) {
    const r = await this.pool.query('DELETE FROM payments.scenario_overrides WHERE order_id = $1', [orderId]);
    return r.rowCount === 1;
  }
}

module.exports = { PaymentService, requestHash };
