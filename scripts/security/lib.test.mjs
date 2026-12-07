// Task 31 regression test for the security harness's http() helper (node --test).
//
// Finding (Task 31 regression, attack A1 "saw 0"): the harness reused a keep-alive socket that the
// gateway had just closed after its 5 s idle timeout. The request never reached the gateway (no
// log line) and fetch failed, so an attack was recorded as FAIL with status 0. That is a client
// transport race, not a server answer. http() now retries ONCE when the socket was closed before
// any response byte, and keeps the transport error text when it still fails.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { http, transportRetries } from './lib.mjs';

function serve(handler) {
  return new Promise((resolve) => {
    const s = createServer(handler);
    s.listen(0, '127.0.0.1', () => resolve(s));
  });
}

test('a socket closed before any response is retried once and the real answer is recorded', async () => {
  let n = 0;
  const s = await serve((req, res) => {
    n++;
    if (n === 1) { req.socket.destroy(); return; } // the stale-socket case: no response at all
    res.writeHead(404, { 'content-type': 'application/json' }).end('{"error":"NOT_FOUND"}');
  });
  const before = transportRetries.count;
  try {
    const r = await http('GET', `http://127.0.0.1:${s.address().port}/orders/x`);
    assert.equal(r.status, 404);
    assert.equal(n, 2, 'the server saw the retry');
    assert.equal(transportRetries.count, before + 1);
  } finally { s.close(); }
});

test('a server that never answers still fails, with the transport error kept as text', async () => {
  const s = await serve((req) => { req.socket.destroy(); });
  try {
    const r = await http('GET', `http://127.0.0.1:${s.address().port}/x`);
    assert.equal(r.status, 0);
    assert.match(r.text, /ECONNRESET|UND_ERR_SOCKET|socket|closed/i);
  } finally { s.close(); }
});

test('a refused connection is not retried (nothing is listening)', async () => {
  const s = await serve(() => {});
  const port = s.address().port;
  await new Promise((r) => s.close(r));
  const before = transportRetries.count;
  const r = await http('GET', `http://127.0.0.1:${port}/x`);
  assert.equal(r.status, 0);
  assert.equal(transportRetries.count, before, 'ECONNREFUSED is a real outage, never retried');
});
