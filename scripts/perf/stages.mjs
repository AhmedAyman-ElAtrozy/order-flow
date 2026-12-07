// Task 30: where does end-to-end completion go? For a level's orders (by SKU prefix), the time
// between consecutive history rows: created -> STOCK_RESERVED (Orchestrator relay, Kafka,
// Inventory, Inventory relay, Kafka, consumer), STOCK_RESERVED -> PAYMENT_PENDING (payment
// initiator picks the order up), PAYMENT_PENDING -> CONFIRMED (adapter call and answer stored).
// Percentiles in ms, from orders.order_history (clock_timestamp per row). Output: JSON.
//
//   node scripts/perf/stages.mjs <raw level json> [<raw level json> ...]
import { readFileSync } from 'node:fs';
import { readDevEnv, sql } from '../security/lib.mjs';

const env = readDevEnv();
const out = {};
for (const f of process.argv.slice(2)) {
  const lv = JSON.parse(readFileSync(f, 'utf8'));
  const p = lv.skuPrefix;
  if (!/^[A-Z0-9-]+$/.test(p || '')) throw new Error(`bad prefix in ${f}`);
  const q = `
WITH lv AS (SELECT DISTINCT order_id FROM orders.order_items WHERE sku LIKE '${p}%'),
t AS (
  SELECT o.id, o.created_at AS created,
    (SELECT min(at) FROM orders.order_history h WHERE h.order_id = o.id AND h.to_status = 'STOCK_RESERVED') AS reserved,
    (SELECT min(at) FROM orders.order_history h WHERE h.order_id = o.id AND h.to_status = 'PAYMENT_PENDING') AS pending,
    (SELECT min(at) FROM orders.order_history h WHERE h.order_id = o.id AND h.to_status = 'CONFIRMED') AS confirmed
  FROM orders.orders o JOIN lv ON lv.order_id = o.id),
d AS (SELECT EXTRACT(EPOCH FROM reserved - created) * 1000 AS a, EXTRACT(EPOCH FROM pending - reserved) * 1000 AS b,
             EXTRACT(EPOCH FROM confirmed - pending) * 1000 AS c, EXTRACT(EPOCH FROM confirmed - created) * 1000 AS e
        FROM t WHERE confirmed IS NOT NULL)
SELECT count(*),
  ${['a', 'b', 'c', 'e'].map((k) => [0.5, 0.95, 0.99].map((q) => `round((percentile_cont(${q}) WITHIN GROUP (ORDER BY ${k}))::numeric, 1)`).join(', ') + `, round(avg(${k})::numeric, 1), round(max(${k})::numeric, 1)`).join(',\n  ')}
FROM d;`;
  const r = sql(env, q)[0].map(Number);
  const names = ['createdToReserved', 'reservedToPaymentPending', 'paymentPendingToConfirmed', 'createdToConfirmed'];
  const stages = {};
  names.forEach((n, i) => { const o = 1 + i * 5; stages[n] = { p50ms: r[o], p95ms: r[o + 1], p99ms: r[o + 2], avgms: r[o + 3], maxms: r[o + 4] }; });
  out[`${lv.label}-L${String(lv.rate).padStart(2, '0')}`] = { skuPrefix: p, orders: r[0], stages };
}
console.log(JSON.stringify(out, null, 2));
