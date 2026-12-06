'use strict';

const { signedHeaders } = require('./signer');
const metrics = require('../metrics');

// CallbackDispatcher delivers the durable payments.callbacks rows (Task 21).
//
// One row at a time is CLAIMED: in one short statement its tries are bumped and its
// next_try_at is pushed out by a lease, then the transaction commits and the HTTP
// call is made with no transaction open. Several adapters are safe (SKIP LOCKED in
// the claim); a process that dies mid-send leaves the row to be retried when the
// lease ends (the receiver deduplicates by providerEventId).
//
// Every try sends the SAME stored body bytes with the SAME providerEventId, signed
// again with a FRESH timestamp. Outcome:
//   200            -> DELIVERED
//   400 / 401      -> DEAD (the receiver says it will never accept it): ERROR log, no retry
//   anything else  -> retry with exponential back-off capped at maxBackoffMs (60 s),
//                     forever: a callback is never dropped silently. Crossing
//                     alertAfterTries logs ERROR once (the row stays visible).

const CLAIM = `
  UPDATE payments.callbacks c
     SET tries = c.tries + 1, next_try_at = now() + $1::bigint * interval '1 millisecond', updated_at = now()
   WHERE c.provider_event_id = (
         SELECT provider_event_id FROM payments.callbacks
          WHERE status = 'PENDING' AND next_try_at <= now()
          ORDER BY next_try_at
          LIMIT 1
          FOR UPDATE SKIP LOCKED)
  RETURNING c.provider_event_id, c.attempt_id, c.callback_url, c.correlation_id, c.body, c.tries`;

class CallbackDispatcher {
  constructor({ pool, logger, secret, timeoutMs, intervalMs, retryBaseMs, maxBackoffMs, leaseMs, alertAfterTries = 10 }) {
    this.pool = pool;
    this.logger = logger;
    this.secret = secret;
    this.timeoutMs = timeoutMs;
    this.intervalMs = intervalMs;
    this.retryBaseMs = retryBaseMs;
    this.maxBackoffMs = maxBackoffMs;
    this.leaseMs = leaseMs;
    this.alertAfterTries = alertAfterTries;
    this.running = false;
    this.timer = null;
    this.current = null;
    this.failures = 0;
    this.undeliveredAlerts = 0; // counter of rows that crossed alertAfterTries (metric field in logs)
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
      const sent = await this.runOnce();
      this.failures = 0;
      if (sent > 0) next = 0; // more may be due
    } catch (err) {
      this.failures++;
      next = Math.min(this.intervalMs * 2 ** this.failures, this.maxBackoffMs);
      this.logger.warn({ event: 'callback_dispatch_retry', attempt: this.failures, retryInMs: next, err: err.message },
        'callback dispatcher failed; will retry (nothing dropped)');
    }
    this.schedule(next);
  }

  backoffMs(tries) {
    return Math.min(this.retryBaseMs * 2 ** Math.max(tries - 1, 0), this.maxBackoffMs);
  }

  // runOnce delivers up to `max` due callbacks, one at a time. Returns how many it tried.
  async runOnce(max = 50) {
    let n = 0;
    for (; n < max; n++) {
      const r = await this.pool.query(CLAIM, [this.leaseMs]);
      if (r.rowCount === 0) break;
      await this.deliver(r.rows[0]);
    }
    return n;
  }

  async deliver(row) {
    const log = this.logger.child({
      providerEventId: row.provider_event_id,
      attemptId: row.attempt_id,
      orderId: JSON.parse(row.body).orderId,
      correlationId: row.correlation_id,
    });
    const bytes = Buffer.from(row.body, 'utf8');
    let status = 0;
    let error = null;
    try {
      const res = await fetch(row.callback_url, {
        method: 'POST',
        headers: signedHeaders(this.secret, bytes, row.correlation_id),
        body: bytes,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
      status = res.status;
      await res.arrayBuffer().catch(() => {});
    } catch (err) {
      error = err.name === 'TimeoutError' ? 'timeout' : err.message;
    }

    if (status === 200) {
      await this.pool.query(
        `UPDATE payments.callbacks SET status = 'DELIVERED', last_status = 200, last_error = NULL, delivered_at = now(), updated_at = now()
          WHERE provider_event_id = $1`,
        [row.provider_event_id],
      );
      log.info({ event: 'callback_delivered', try: row.tries }, 'callback delivered');
      metrics.callbacksDelivered.inc();
      return;
    }
    if (status === 400 || status === 401) {
      await this.pool.query(
        `UPDATE payments.callbacks SET status = 'DEAD', last_status = $2, updated_at = now() WHERE provider_event_id = $1`,
        [row.provider_event_id, status],
      );
      log.error({ event: 'callback_dead', status, try: row.tries }, 'callback rejected by the receiver (400/401): marked DEAD, not retried');
      return;
    }
    const wait = this.backoffMs(row.tries);
    await this.pool.query(
      `UPDATE payments.callbacks SET last_status = $2, last_error = $3, next_try_at = now() + $4::bigint * interval '1 millisecond',
              updated_at = now()
        WHERE provider_event_id = $1`,
      [row.provider_event_id, status || null, error ? error.slice(0, 300) : `HTTP ${status}`, wait],
    );
    if (row.tries === this.alertAfterTries) {
      metrics.callbacksUndelivered.inc();
      this.undeliveredAlerts++;
      log.error(
        { event: 'callback_undelivered', try: row.tries, status, err: error, undeliveredAlerts: this.undeliveredAlerts },
        `callback still undelivered after ${row.tries} tries; retrying every ${Math.round(this.maxBackoffMs / 1000)} s at most`,
      );
    } else {
      log.warn({ event: 'callback_retry', try: row.tries, status, err: error, retryInMs: wait }, 'callback not accepted; will retry');
    }
  }
}

module.exports = { CallbackDispatcher };
