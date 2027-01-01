import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import {once} from 'node:events';
import test from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {LITERAL, statement} from './collector-plan.mjs';
import {endpoint} from './collector-proxy.mjs';

const TOKEN = 'af1_' + '0'.repeat(64);
const HEADERS = {'x-audit-customer': 'load-01', 'x-audit-source': 'mysql-load-01'};
const event = (marker, change) => ({customerId: 'load-01', sourceId: 'mysql-load-01', query: statement(marker).replace(LITERAL, '?'), ...change});

// The endpoint without TLS in front of an intake that gives one fixed answer.
async function withEndpoint(answer, run) {
  const listen = async handler => {
    const server = http.createServer(handler).listen(0, '127.0.0.1');
    await once(server, 'listening');
    return server;
  };
  const intake = await listen(async (req, res) => { for await (const part of req) void part; answer(res); });
  const tls = endpoint(`http://127.0.0.1:${intake.address().port}/api/v1/`);
  const server = await listen(tls.handle);
  const port = server.address().port;
  const send = async (path, body, headers = HEADERS) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/v1/${path}`, {method: body === undefined ? 'GET' : 'POST', headers,
      body: body === undefined ? undefined : JSON.stringify(body)});
    await response.arrayBuffer();
    return response.status;
  };
  try { await run({send, port, tls}); } finally {
    for (const s of [server, intake]) { s.closeAllConnections(); s.close(); }
  }
}
const accepts = res => res.end('{"rejected":[]}');

test('a delivery is recorded by its aliases and is nothing unexpected', () => withEndpoint(accepts, async ({send, tls}) => {
  assert.equal(await send('events/batch', [event('r_0'), event('r_1')]), 200);
  assert.deepEqual(tls.state(), {accounted: 2, open: 0, violations: 0});
  const {requests, violations} = tls.journal();
  assert.equal(violations, 0);
  assert.deepEqual(requests.map(q => q.accepted), [['r_0', 'r_1']]);
}));

test('something unexpected stays in the state and the journal after a later success', () => withEndpoint(accepts, async ({send, tls}) => {
  const bad = [
    ['events/batch', [event('r_0', {query: statement('r_0')})]], ['events/batch', [event('r_0', {rawLog: 'x'})]],
    ['events/batch', [event('r_0', {resource: TOKEN})]], ['events/batch', [event('r_0', {customerId: 'load-02'})]], ['somewhere/else']
  ];
  for (const [path, body] of bad) assert.equal(await send(path, body), 400);
  assert.equal(await send('events/batch', [event('r_0')]), 200);
  assert.deepEqual(tls.state(), {accounted: 1, open: 0, violations: bad.length});
  assert.equal(tls.journal().violations, bad.length);
}));

test('a token in an answer of intake is unexpected', () => withEndpoint(res => res.end(TOKEN), async ({send, tls}) => {
  assert.equal(await send('source/verify'), 400);
  assert.equal(tls.journal().violations, 1);
}));

// Stopping the collector can do this. What it had sent by then is checked all the same.
test('a request that breaks off is not unexpected unless its part is', () => withEndpoint(accepts, async ({port, tls}) => {
  for (const [part, violations] of [['[{"customerId":', 0], [LITERAL, 1]]) {
    const socket = net.connect(port, '127.0.0.1');
    await once(socket, 'connect');
    socket.write(`POST /api/v1/events/batch HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\n${part}`);
    while (!tls.state().open) await sleep(5);
    await sleep(50);
    socket.destroy();
    while (tls.state().open) await sleep(5);
    assert.deepEqual(tls.state(), {accounted: 0, open: 0, violations});
  }
  assert.deepEqual(tls.journal().requests, []);
}));

test('an answer of intake that breaks off counts as none', () => withEndpoint(res => {
  res.writeHead(200, {'Content-Length': 1000});
  res.write('{"rej');
  setTimeout(() => res.destroy(), 20);
}, async ({send, tls}) => {
  assert.equal(await send('events/batch', [event('r_0')]), 502);
  assert.deepEqual(tls.state(), {accounted: 0, open: 0, violations: 0});
  assert.deepEqual(tls.journal().requests.map(q => [q.status, q.accepted]), [[502, []]]);
}));
