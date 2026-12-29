import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import {once} from 'node:events';
import test from 'node:test';
import {createReceiver} from './receiver.mjs';

const id = n => `00000000-0000-0000-0000-${String(n).padStart(12, '0')}`;
function message(customer, n, extra = '') {
  const subject = `[AuditFlow] ${customer}-exports`;
  return {text: subject, mrkdwn: false, blocks: [
    {type: 'section', text: {type: 'plain_text', text: `${subject}\nCustomer: ${customer}\nEvent: DATA_EXPORT EXPORT_CSV${extra}`}},
    {type: 'section', text: {type: 'mrkdwn', text: `<https://console.example.invalid/alerts/${id(n)}|Open this alert in AuditFlow>`}}]};
}

// Real requests over the loopback of the test process. Only TLS is missing.
async function receiving(t, receivers, options = {}) {
  let time = 1000;
  const receiver = createReceiver({customers: 16, receivers: {'load-02': 'unapproved', ...receivers}, slowMs: 40,
    retryAfterSeconds: 7, capacity: 3, now: () => time++, ...options});
  const servers = [http.createServer(receiver.webhook), http.createServer(receiver.email)];
  for (const server of servers) await once(server.listen(0, '127.0.0.1'), 'listening');
  t.after(() => servers.forEach(server => { server.closeAllConnections(); server.close(); }));
  const url = i => `http://127.0.0.1:${servers[i].address().port}`;
  const send = (path, body, init = {}) => fetch(url(0) + path, {method: 'POST', body: JSON.stringify(body),
    headers: {'User-Agent': 'Java-http-client/17.0.21'}, ...init});
  const read = () => receiver.receipts().trim().split('\n').map(line => JSON.parse(line));
  // Sends the start of a body, then hangs up.
  const abort = (i, path) => new Promise(resolve => {
    const {port} = servers[i].address();
    servers[i].once('request', req => {
      req.socket.once('close', () => setImmediate(resolve));
      setTimeout(() => socket.destroy(), 20);
    });
    const socket = net.connect(port, '127.0.0.1', () =>
      socket.write(`POST ${path} HTTP/1.1\r\nHost: receivers\r\nContent-Length: 500\r\n\r\n{"text":`));
    socket.on('error', () => {});
  });
  return {send, abort, email: () => fetch(url(1) + '/', {method: 'POST', body: 'Action=SendEmail'}), read};
}

test('a healthy receiver confirms and remembers when', async t => {
  const {send, read} = await receiving(t);
  assert.equal((await send('/load-01', message('load-01', 1))).status, 200);
  assert.equal((await send('/load-01', message('load-01', 1))).status, 200);
  // Customer, alert, first and last arrival, requests, first confirmation, confirmations.
  assert.deepEqual(read(), [{violations: {}, forgotten: 0}, ['load-01', id(1), 1000, 1002, 2, 1001, 2]]);
});

test('each kind of faulty receiver answers in its own way', async t => {
  const {send, read} = await receiving(t, {'load-03': 'slow', 'load-04': 'refuse', 'load-05': 'fail'});
  const started = performance.now();
  assert.equal((await send('/load-03', message('load-03', 3))).status, 200);
  assert.ok(performance.now() - started >= 35);
  const refused = await send('/load-04', message('load-04', 4));
  assert.deepEqual([refused.status, refused.headers.get('retry-after')], [429, '7']);
  assert.equal((await send('/load-05', message('load-05', 5))).status, 503);
  const [state, ...receipts] = read();
  assert.deepEqual(state.violations, {});
  assert.deepEqual(receipts.map(r => [r[0], r[5] !== null, r[6]]), [['load-03', true, 1], ['load-04', false, 0], ['load-05', false, 0]]);
});

test('a hanging receiver takes the request and never answers', async t => {
  const {send, read} = await receiving(t, {'load-03': 'hang'});
  await assert.rejects(send('/load-03', message('load-03', 1), {signal: AbortSignal.timeout(100)}), {name: 'TimeoutError'});
  assert.deepEqual(read()[1].slice(4), [1, null, 0]);
});

test('an answer that nobody waits for any more is no confirmation', async t => {
  const {send, read} = await receiving(t, {'load-03': 'slow'}, {slowMs: 150});
  await assert.rejects(send('/load-03', message('load-03', 1), {signal: AbortSignal.timeout(50)}));
  await new Promise(resolve => setTimeout(resolve, 200));
  assert.deepEqual(read()[1].slice(4), [1, null, 0]);
});

test('anything that reaches the wrong place is remembered without its content', async t => {
  const {send, email, read} = await receiving(t);
  const violation = async (request, reason) => {
    const before = read()[0].violations[reason] ?? 0;
    assert.equal((await request).status, 400);
    assert.equal(read()[0].violations[reason], before + 1, reason);
  };
  await violation(send('/load-02', message('load-02', 1)), 'unapproved destination');
  await violation(email(), 'unapproved destination');
  await violation(send('/load-17', message('load-17', 1)), 'unknown destination');
  await violation(send('/', message('load-01', 1)), 'unknown destination');
  await violation(send('/load-01', message('load-03', 1)), 'alert of another customer');
  await violation(send('/load-01', message('load-01', 1, '\nload-03')), 'alert of another customer');
  await violation(send('/load-01', message('load-01', 1, '\nload-01-user-7')), 'excluded field');
  await violation(send('/load-01', {text: 'load-01'}), 'unexpected message');
  await violation(send('/load-01', message('load-01', 1, 'x'.repeat(70000))), 'unexpected message');
  assert.equal(read().length, 1);
  await send('/load-01', message('load-01', 9));
  await violation(send('/load-03', message('load-03', 9)), 'alert of another customer');
  assert.ok(!JSON.stringify(read()[0]).includes('load-'));
});

test('a request to the wrong place counts even if it is cut off', async t => {
  const {abort, read} = await receiving(t);
  await abort(0, '/load-01');
  assert.deepEqual(read(), [{violations: {}, forgotten: 0}]);
  await abort(0, '/load-02');
  assert.deepEqual(read()[0].violations, {'unapproved destination': 1});
  await abort(1, '/');
  assert.deepEqual(read()[0].violations, {'unapproved destination': 2});
  await abort(0, '/load-17');
  assert.equal(read()[0].violations['unknown destination'], 1);
});

test('memory is bounded and a forgotten alert is counted', async t => {
  const {send, read} = await receiving(t);
  for (let i = 0; i < 5; i++) assert.equal((await send('/load-01', message('load-01', i))).status, 200);
  await send('/load-01', message('load-01', 0));
  const [state, ...receipts] = read();
  assert.equal(state.forgotten, 2);
  assert.equal(receipts.length, 3);
  assert.equal(receipts[0][4], 2);
});
