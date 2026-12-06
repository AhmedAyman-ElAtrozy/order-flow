'use strict';

const { loadConfig } = require('./config');
const { logger } = require('./logger');
const { createPool } = require('./db');
const { migrate } = require('./migrations');
const { PaymentService } = require('./paymentService');
const { DelayedOutcomeWorker } = require('./scenarios/delayedOutcomeWorker');
const { CallbackDispatcher } = require('./webhooks/dispatcher');
const { createApp } = require('./app');
const { watchPool, startMetricsServer } = require('./metrics');

// start: config, pool, migrations (as payments_svc), the durable worker, then HTTP.
// Exported so tests can run the real server in-process on port 0.
async function start(env = process.env) {
  const config = loadConfig(env);
  const pool = createPool(config.db);
  const applied = await migrate(pool);
  if (applied.length > 0) logger.info({ event: 'migrated', versions: applied }, 'payments schema migrated');
  const service = new PaymentService({ pool, config, logger });
  const worker = new DelayedOutcomeWorker({
    pool,
    logger,
    intervalMs: config.worker.intervalMs,
    maxBackoffMs: config.worker.maxBackoffMs,
  });
  const dispatcher = new CallbackDispatcher({ pool, logger, ...config.callbacks });
  const app = createApp({ config, service, logger });
  watchPool(pool);
  const metricsServer = startMetricsServer(config.metrics.host, config.metrics.port);
  const server = await new Promise((resolve, reject) => {
    const s = app.listen(config.http.port, config.http.host, () => resolve(s));
    s.on('error', reject);
  });
  server.keepAliveTimeout = 5000;
  worker.start();
  if (config.callbacks.dispatchEnabled) dispatcher.start();
  else logger.warn({ event: 'callback_dispatch_disabled' }, 'callbacks are stored but NOT sent (PAYMENT_CALLBACK_DISPATCH_ENABLED=false)');
  const addr = server.address();
  logger.info(
    { event: 'listening', host: addr.address, port: addr.port, testApi: config.enableTestApi, defaultScenario: config.defaultScenario },
    'payment-adapter listening',
  );

  async function stop() {
    await new Promise((resolve) => server.close(() => resolve()));
    if (metricsServer) await new Promise((resolve) => metricsServer.close(() => resolve()));
    await worker.stop();
    await dispatcher.stop();
    await pool.end();
  }
  return { server, pool, worker, dispatcher, service, config, port: addr.port, stop };
}

if (require.main === module) {
  start().then(
    (h) => {
      let stopping = false;
      const shutdown = (signal) => {
        if (stopping) return;
        stopping = true;
        logger.info({ event: 'shutdown', signal }, 'stopping');
        h.stop().then(
          () => process.exit(0),
          () => process.exit(1),
        );
      };
      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
    },
    (err) => {
      logger.fatal({ event: 'startup_failed', err: err.message }, 'payment-adapter failed to start');
      process.exit(1);
    },
  );
}

module.exports = { start };
