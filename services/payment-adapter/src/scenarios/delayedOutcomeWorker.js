'use strict';

const { randomUUID } = require('node:crypto');
const { inTx } = require('../db');
const metrics = require('../metrics');

// DelayedOutcomeWorker applies the outcome of DELAYED_SUCCESS / DELAYED_FAIL payments
// when it is due. The timer is durable: due_at and due_status live on the payment row,
// so a restart loses nothing (in-memory timers would). Several instances are safe:
// each row is taken with FOR UPDATE SKIP LOCKED, so two workers never apply the same
// outcome, and the UPDATE is guarded by status = 'PENDING'.
//
// One transaction per payment: the status change, (for CONFIRMED) the charge row,
// and the signed callback's durable row (Task 21) commit together.
//
// Failures (database down) are retried with a capped exponential back-off; a row is
// never skipped, because it stays due until its transaction commits.

const APPLY_ONE = `
  SELECT attempt_id, order_id, amount_minor, currency, due_status, correlation_id, callback_url
    FROM payments.payments
   WHERE due_at IS NOT NULL AND due_at <= now()
   ORDER BY due_at
   LIMIT 1
   FOR UPDATE SKIP LOCKED`;

class DelayedOutcomeWorker {
  constructor({ pool, logger, intervalMs, maxBackoffMs, batch = 100 }) {
    this.pool = pool;
    this.logger = logger;
    this.intervalMs = intervalMs;
    this.maxBackoffMs = maxBackoffMs;
    this.batch = batch;
    this.timer = null;
    this.running = false;
    this.failures = 0;
    this.current = null;
  }

  start() {
    this.running = true;
    this.schedule(0);
  }

  async stop() {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
    if (this.current) await this.current.catch(() => {});
  }

  schedule(ms) {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.current = this.tick().finally(() => {
        this.current = null;
      });
    }, ms);
  }

  async tick() {
    let next = this.intervalMs;
    try {
      await this.runOnce();
      this.failures = 0;
    } catch (err) {
      this.failures++;
      next = Math.min(this.intervalMs * 2 ** this.failures, this.maxBackoffMs);
      this.logger.warn(
        { event: 'delayed_outcome_retry', attempt: this.failures, retryInMs: next, err: err.message },
        'delayed-outcome worker failed; will retry (nothing skipped)',
      );
    }
    this.schedule(next);
  }

  // runOnce applies up to `batch` due outcomes and returns how many it applied.
  async runOnce() {
    let applied = 0;
    for (let i = 0; i < this.batch; i++) {
      const done = await inTx(this.pool, async (tx) => {
        const r = await tx.query(APPLY_ONE);
        if (r.rowCount === 0) return null;
        const p = r.rows[0];
        const upd = await tx.query(
          `UPDATE payments.payments
              SET status = due_status, due_at = NULL, due_status = NULL, updated_at = now()
            WHERE attempt_id = $1 AND status = 'PENDING'
            RETURNING status, updated_at`,
          [p.attempt_id],
        );
        if (upd.rowCount === 0) return { ...p, status: undefined };
        const { status, updated_at: occurredAt } = upd.rows[0];
        if (status === 'CONFIRMED') {
          await tx.query('INSERT INTO payments.charges (attempt_id, amount_minor, currency) VALUES ($1, $2, $3)', [
            p.attempt_id,
            p.amount_minor,
            p.currency,
          ]);
        }
        // The outcome became final after a PENDING answer: the Orchestrator learns it
        // by a signed callback. The exact body string is stored once and sent as is.
        const providerEventId = randomUUID();
        const body = callbackBody({ providerEventId, attemptId: p.attempt_id, orderId: p.order_id, status, occurredAt });
        await tx.query(
          `INSERT INTO payments.callbacks (provider_event_id, attempt_id, callback_url, correlation_id, body)
           VALUES ($1, $2, $3, $4, $5)`,
          [providerEventId, p.attempt_id, p.callback_url, p.correlation_id, body],
        );
        return { ...p, status, providerEventId };
      });
      if (!done) break;
      applied++;
      if (done.status === 'CONFIRMED') metrics.charges.inc(); // after the commit
      this.logger.info(
        {
          event: 'delayed_outcome_applied',
          attemptId: done.attempt_id,
          orderId: done.order_id,
          correlationId: done.correlation_id,
          status: done.status,
          providerEventId: done.providerEventId,
        },
        'delayed payment outcome applied; callback queued',
      );
    }
    return applied;
  }
}

// callbackBody is the contract's callback JSON (contracts/http.md), fields in the
// contract's order, occurredAt in ISO-8601 UTC with milliseconds and Z.
function callbackBody({ providerEventId, attemptId, orderId, status, occurredAt }) {
  return JSON.stringify({ providerEventId, attemptId, orderId, status, occurredAt: occurredAt.toISOString() });
}

module.exports = { DelayedOutcomeWorker, callbackBody };
