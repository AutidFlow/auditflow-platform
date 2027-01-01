// The real client of the auditors against two gateways on the loopback of this process. Its long waits are fifty
// times shorter here, and so are the largest report and the limit of the gateway, so that they keep their relation.
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import http from 'node:http';
import test from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {fileURLToPath} from 'node:url';
import {REPORT_BYTES_PER_SECOND} from './auditing.mjs';
import {LIST} from './breaks.mjs';
import {GATEWAY_LIMIT_SECONDS} from './held.mjs';
import {REPORT_MS, STALL_MS, START_MS} from './patience.mjs';
import {plan, settings} from './schedule.mjs';

const FASTER = 50, CUSTOMERS = Array.from({length: 16}, (_, i) => 'load-' + String(i + 1).padStart(2, '0'));
const SHA = 'a'.repeat(64);
// As TextLayout of the gateway writes it, with the longest values of the load.
const line = (customer, n) => `2026-12-24T00:00:00.123Z | evt-${n} | DATABASE_QUERY | SELECT | ${customer}-user-999 | ${customer}-resource-30 | - | risk=MEDIUM anomalous`
  + ` | controls=CC6.1,CC6.2,CC6.3,CC6.6,CC7.2 | source=source-${customer} | customer_id=${customer}/day=2026-12-24/${SHA}.jsonl#${SHA}\n`;
const head = (customer, n) => `SOC 2 Evidence Report\n\nCustomer: ${customer}\nEvents: ${n}\n\n`, tail = n => `\nCoverage: UNVERIFIED\nEND OF REPORT, ${n} events\n`;
const COMPLETE = plan(settings(LIST.find(l => l.name === 'complete').env)).largest;
const secondsFor = events => events * line('load-01', 1999999).length / REPORT_BYTES_PER_SECOND;

test('the largest report fits into the limit of the gateway, and the client waits longer than the gateway', () => {
  for (const {env} of LIST.filter(l => l.env.AUDITORS)) assert.ok(secondsFor(plan(settings(env)).largest) < GATEWAY_LIMIT_SECONDS / 2);
  // At the end of 'complete' it takes longer than the client may wait for a first answer.
  assert.ok(secondsFor(COMPLETE) > START_MS / 1000);
  // No plan gives one customer more events than this.
  assert.ok(secondsFor(2000000) < GATEWAY_LIMIT_SECONDS);
  assert.ok(REPORT_MS > 1000 * GATEWAY_LIMIT_SECONDS);
  // server.tomcat.connection-timeout of the gateway, after which it ends a report that it cannot send.
  assert.ok(STALL_MS > 20000);
});

const kindOf = url => url.pathname.endsWith('/summary') ? 'summary' : url.pathname.includes('/reports/') ? 'export' : url.pathname.endsWith('/dry-run') ? 'preview'
  : url.pathname.endsWith('/stats') ? 'statistics' : url.searchParams.has('q') ? 'search' : 'list';

// Runs the client for some seconds. `special` can answer a request in its own way and then returns true.
// `clock` lets the time of day of the client pass faster.
async function audit(t, {seconds, special = () => false, lose = '', clock = 1}) {
  const servers = await Promise.all([0, 1].map(async copy => {
    const server = http.createServer(async (req, res) => {
      for await (const part of req) void part;
      const url = new URL(req.url, 'http://gateway'), customer = req.headers.authorization?.slice('Bearer '.length), kind = kindOf(url);
      if (await special({kind, customer, copy, res})) return;
      if (!customer || kind !== 'export') return res.end('{}');
      // The one who gives up reads a megabyte first.
      const n = customer === 'load-05' ? 4000 : 20;
      res.end(head(customer, n) + Array.from({length: n}, (_, i) => line(customer, i)).join('') + tail(n));
    });
    await once(server.listen(0, '127.0.0.1'), 'listening');
    return server;
  }));
  t.after(() => servers.forEach(server => { server.closeAllConnections(); server.close(); }));
  const preload = `const ports = ${JSON.stringify(servers.map(s => s.address().port))}, {fetch, setTimeout, Date: {now}} = globalThis, began = now();
    const shorter = ms => ms >= 20000 ? ms / ${FASTER} : ms, {timeout} = AbortSignal;
    globalThis.fetch = (url, init) => fetch(String(url).replace(/^http:..test-api-gateway-service-(.):8080/, (_, n) => 'http://127.0.0.1:' + ports[n - 1]), init);
    globalThis.setTimeout = (run, ms, ...more) => setTimeout(run, shorter(ms), ...more);
    AbortSignal.timeout = ms => timeout.call(AbortSignal, shorter(ms));
    Date.now = () => began + (now() - began) * ${clock};`;
  const client = spawn(process.execPath, ['--import', 'data:text/javascript,' + encodeURIComponent(preload), fileURLToPath(new URL('auditors.mjs', import.meta.url)), 'run', seconds],
    {env: {PROJECT: 'test', GATEWAY_COPIES: '2', LOSE: lose}});
  client.stdin.end(JSON.stringify({from: 1, to: 2, customers: CUSTOMERS.map(name => ({name, token: name}))}));
  let output = '', errors = '';
  client.stdout.on('data', text => { output += text; });
  client.stderr.on('data', text => { errors += text; });
  const [code] = await once(client, 'close');
  return {code, errors, result: output ? JSON.parse(output) : null};
}
const LOSE = 'gateway=1@400';

test('a report may take longer than any other answer, up to the limit of the gateway', async t => {
  const n = Math.round(COMPLETE / FASTER);
  async function largest({kind, customer, res}) {
    if (kind !== 'export' || customer !== 'load-01') return false;
    const cut = setTimeout(() => res.destroy(), 1000 * GATEWAY_LIMIT_SECONDS / FASTER);
    res.on('close', () => clearTimeout(cut));
    res.write(head(customer, n));
    for (let i = 0; i < n; i += 200) {
      if (!res.write(Array.from({length: Math.min(200, n - i)}, (_, j) => line(customer, i + j)).join(''))) await once(res, 'drain');
    }
    res.end(tail(n));
    return true;
  }
  const {code, errors, result} = await audit(t, {seconds: 2, special: largest, lose: LOSE});
  assert.equal(code, 0, errors);
  assert.ok(result.longestExport.ms > START_MS / FASTER, `it took ${result.longestExport.ms} ms`);
  assert.equal(result.longestExport.events, n);
  assert.deepEqual([result.broken, result.unexplained, result.endedByClient, result.waitedInVain, result.cutAtEnd], [{}, 0, {}, 0, 0]);
});

const standsStill = ({kind, customer, res}) => kind === 'export' && customer === 'load-01' && res.write(head(customer, 9) + line(customer, 0)) !== undefined;
const silent = ({kind, customer}) => kind === 'statistics' && customer === 'load-10';

test('the client ends an answer that stands still or never begins, and says that it was the client', async t => {
  const runs = await Promise.all([[standsStill, 'export', /stood still for 60 s/], [silent, 'statistics', /got no answer within 120 s/]].map(async ([special, kind, why]) =>
    [kind, why, await audit(t, {seconds: 1, special, lose: LOSE}), await audit(t, {seconds: 1, special})]));
  for (const [kind, why, balanced, plain] of runs) {
    assert.deepEqual([balanced.code, balanced.result.broken, balanced.result.unexplained], [1, {}, 0], balanced.errors);
    assert.deepEqual(Object.keys(balanced.result.endedByClient), [kind]);
    assert.ok(balanced.result.waitedInVain > 0);
    assert.match(balanced.errors, /the client waited in vain and ended requests itself/);
    assert.match(balanced.errors, why);
    assert.doesNotMatch(balanced.errors, /connections broke/);
    // Without a planned loss the client stops at once.
    assert.deepEqual([plain.code, plain.result], [1, null]);
    assert.match(plain.errors, /EndedByClient: The client ended a request of load-\d\d/);
    assert.match(plain.errors, why);
  }
});

test('a connection that the gateway breaks is not an end of the client', async t => {
  const breaks = ({kind, customer, res}) => {
    if (kind !== 'export' || customer !== 'load-01') return false;
    res.write(head(customer, 9) + line(customer, 0), () => setTimeout(() => res.destroy(), 50));
    return true;
  };
  const {code, errors, result} = await audit(t, {seconds: 1, special: breaks, lose: LOSE});
  assert.deepEqual([code, Object.keys(result.broken), result.endedByClient, result.waitedInVain], [1, ['export'], {}, 0], errors);
  assert.ok(result.unexplained > 0);
  assert.match(errors, /connections broke that no lost copy explains/);
});

test('a report that is still under way half a minute after the auditors stopped is given up and counted by itself', async t => {
  let closed = 0;
  async function endless({kind, customer, res}) {
    if (kind !== 'export' || customer !== 'load-01') return false;
    res.on('close', () => closed++);
    res.write(head(customer, 1000000));
    for (let i = 0; !res.destroyed; i++) { res.write(line(customer, i)); await sleep(20); }
    return true;
  }
  const {code, errors, result} = await audit(t, {seconds: 10, special: endless, lose: LOSE, clock: 10});
  assert.equal(code, 0, errors);
  assert.deepEqual([result.cutAtEnd, closed, result.broken, result.endedByClient], [1, 1, {}, {}]);
  assert.ok(result.abandoned > 0);
});
