'use strict';

const { withClient } = require('./db');

// Migrations for schema "payments", applied at startup by the adapter itself,
// connected as payments_svc (the schema owner). Plain SQL kept in code (the same
// approach as the gateway's identity schema, ADR-023). Append only: never edit an
// applied entry.
const MIGRATIONS = [
  {
    version: 1,
    name: 'create_payments_and_charges',
    sql: `
      CREATE TABLE payments.payments (
        attempt_id     uuid        PRIMARY KEY,
        order_id       uuid        NOT NULL,
        amount_minor   bigint      NOT NULL CHECK (amount_minor > 0 AND amount_minor <= 9007199254740991),
        currency       text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
        request_hash   text        NOT NULL,
        status         text        NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'FAILED')),
        scenario       text        NOT NULL CHECK (scenario IN ('SUCCESS', 'FAIL', 'DELAYED_SUCCESS', 'DELAYED_FAIL',
                                                                'TIMEOUT_CHARGED', 'TIMEOUT_NOT_CHARGED', 'ERROR_THEN_SUCCESS')),
        callback_url   text        NOT NULL,
        correlation_id uuid,
        created_at     timestamptz NOT NULL DEFAULT now(),
        updated_at     timestamptz NOT NULL DEFAULT now(),
        due_at         timestamptz,
        due_status     text        CHECK (due_status IN ('CONFIRMED', 'FAILED')),
        -- a pending outcome is a durable timer: both columns or neither, and only while PENDING
        CONSTRAINT payments_due_pair CHECK ((due_at IS NULL) = (due_status IS NULL)),
        CONSTRAINT payments_due_only_pending CHECK (due_at IS NULL OR status = 'PENDING')
      );
      CREATE INDEX payments_due_idx ON payments.payments (due_at) WHERE due_at IS NOT NULL;
      CREATE INDEX payments_order_idx ON payments.payments (order_id);

      -- The "money moved" ledger: at most one row per attempt by construction (PK).
      -- Inserted only in the transaction that sets the payment CONFIRMED.
      CREATE TABLE payments.charges (
        attempt_id   uuid        PRIMARY KEY REFERENCES payments.payments (attempt_id),
        amount_minor bigint      NOT NULL CHECK (amount_minor > 0),
        currency     text        NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
        charged_at   timestamptz NOT NULL DEFAULT now()
      );

      -- Test API (PAYMENT_ENABLE_TEST_API=true only): scenario chosen per order.
      CREATE TABLE payments.scenario_overrides (
        order_id   uuid        PRIMARY KEY,
        scenario   text        NOT NULL CHECK (scenario IN ('SUCCESS', 'FAIL', 'DELAYED_SUCCESS', 'DELAYED_FAIL',
                                                            'TIMEOUT_CHARGED', 'TIMEOUT_NOT_CHARGED', 'ERROR_THEN_SUCCESS')),
        delay_ms   integer     CHECK (delay_ms BETWEEN 0 AND 600000),
        created_at timestamptz NOT NULL DEFAULT now()
      );

      -- First-try faults (ERROR_THEN_SUCCESS, TIMEOUT_NOT_CHARGED) fire once per attemptId.
      -- This marker is the only thing such a first try writes; no payment, no charge.
      CREATE TABLE payments.first_try_faults (
        attempt_id uuid        PRIMARY KEY,
        scenario   text        NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
      );
    `,
  },
  {
    version: 2,
    name: 'create_callbacks',
    sql: `
      -- Task 21: durable signed callbacks. A row is written in the SAME transaction
      -- that makes a PENDING payment final, so an outcome can never be applied
      -- without its callback (or the reverse). body is the exact JSON string sent on
      -- every try; provider_event_id is generated once and reused on every retry.
      CREATE TABLE payments.callbacks (
        provider_event_id uuid        PRIMARY KEY,
        attempt_id        uuid        NOT NULL UNIQUE REFERENCES payments.payments (attempt_id),
        callback_url      text        NOT NULL,
        correlation_id    uuid,
        body              text        NOT NULL,
        status            text        NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'DELIVERED', 'DEAD')),
        tries             integer     NOT NULL DEFAULT 0 CHECK (tries >= 0),
        next_try_at       timestamptz NOT NULL DEFAULT now(),
        last_status       integer,
        last_error        text,
        created_at        timestamptz NOT NULL DEFAULT now(),
        updated_at        timestamptz NOT NULL DEFAULT now(),
        delivered_at      timestamptz
      );
      CREATE INDEX callbacks_due_idx ON payments.callbacks (next_try_at) WHERE status = 'PENDING';
    `,
  },
  {
    version: 3,
    name: 'scenario_timeout_failed',
    sql: `
      -- Task 23: TIMEOUT_FAILED (override only) joins the scenario CHECKs.
      ALTER TABLE payments.payments DROP CONSTRAINT payments_scenario_check;
      ALTER TABLE payments.payments ADD CONSTRAINT payments_scenario_check CHECK (scenario IN ('SUCCESS', 'FAIL',
        'DELAYED_SUCCESS', 'DELAYED_FAIL', 'TIMEOUT_CHARGED', 'TIMEOUT_NOT_CHARGED', 'ERROR_THEN_SUCCESS', 'TIMEOUT_FAILED'));
      ALTER TABLE payments.scenario_overrides DROP CONSTRAINT scenario_overrides_scenario_check;
      ALTER TABLE payments.scenario_overrides ADD CONSTRAINT scenario_overrides_scenario_check CHECK (scenario IN ('SUCCESS', 'FAIL',
        'DELAYED_SUCCESS', 'DELAYED_FAIL', 'TIMEOUT_CHARGED', 'TIMEOUT_NOT_CHARGED', 'ERROR_THEN_SUCCESS', 'TIMEOUT_FAILED'));
    `,
  },
];

// Arbitrary constant; only this service takes it.
const MIGRATION_LOCK_KEY = 7351662140041;

// migrate applies pending migrations, each in its own transaction together with its
// schema_migrations row. A session advisory lock serialises instances that start at
// the same time, so two of them never race on DDL.
async function migrate(pool) {
  return withClient(pool, (client) => migrateOn(client));
}

async function migrateOn(client) {
  const applied = [];
  {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);
    try {
      await client.query(`
        CREATE TABLE IF NOT EXISTS payments.schema_migrations (
          version    integer     PRIMARY KEY,
          name       text        NOT NULL,
          applied_at timestamptz NOT NULL DEFAULT now()
        )`);
      const { rows } = await client.query('SELECT version FROM payments.schema_migrations');
      const done = new Set(rows.map((r) => r.version));
      for (const m of MIGRATIONS) {
        if (done.has(m.version)) continue;
        await client.query('BEGIN');
        try {
          await client.query(m.sql);
          await client.query('INSERT INTO payments.schema_migrations (version, name) VALUES ($1, $2)', [m.version, m.name]);
          await client.query('COMMIT');
        } catch (err) {
          await client.query('ROLLBACK');
          throw new Error(`migration ${m.version} (${m.name}) failed`, { cause: err });
        }
        applied.push(m.version);
      }
    } finally {
      await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]);
    }
  }
  return applied;
}

module.exports = { migrate, MIGRATIONS };
