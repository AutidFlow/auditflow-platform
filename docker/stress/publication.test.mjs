import assert from 'node:assert/strict';
import test from 'node:test';
import {fromLog, publication} from './publication.mjs';

const CLAIM = 'WITH next AS (\n    SELECT q.id FROM event_publications q ...';
const CHECK = 'WITH locked AS MATERIALIZED (\n    SELECT customer_id FROM event_publications ...';
const EXTEND = "UPDATE event_publications\n   SET lease_until = clock_timestamp() + interval '30 seconds',\n       refused_at = CASE ...";
const scan = (index, extra = {}) => ({'Node Type': 'Index Scan', 'Relation Name': 'event_publications', 'Index Name': index, 'Plan Rows': 1, 'Actual Rows': 1, ...extra});
const log = (query, plan, ms = 1.5) => JSON.stringify({timestamp: '2026-12-29 14:00:01.250 UTC', user: 'demo_enrichment',
  backend_type: 'client backend', message: `duration: ${ms} ms  plan:\n${JSON.stringify({'Query Text': query, Plan: plan})}`});

test('plans of the publication queue are taken from the server log', () => {
  const plan = {'Node Type': 'Nested Loop', 'Join Type': 'Anti', 'Shared Hit Blocks': 40, 'Shared Read Blocks': 2,
    Plans: [scan('event_publications_pending', {Filter: '(ready_at <= now())'}),
      scan('event_publications_customer', {'Index Cond': "((customer_id = 'load-01'::text) AND (lease_token = '0a1b'::uuid))"})]};
  const p = fromLog(log(CLAIM, plan));
  assert.deepEqual([p.kind, p.statement, p.at, p.ms, p.blocks], ['plan', 'claim', Date.UTC(2026, 11, 29, 14, 0, 1, 250), 1.5, 42]);
  assert.equal(p.shape, 'Nested Loop Anti(Index Scan event_publications_pending, Index Scan event_publications_customer)');
  // Neither values nor the text of the statement are kept.
  assert.ok(!/load-01|0a1b|Query Text|SELECT/.test(JSON.stringify(p)));
  assert.equal(p.generic, false);
  assert.equal(fromLog(log(CHECK, scan('event_publications_pkey', {'Index Cond': '(id = $1)'}))).generic, true);
  assert.equal(fromLog(log(CHECK, scan('event_publications_pkey'))).statement, 'check');
  // The lease of a batch is extended before it is sent.
  assert.equal(fromLog(log(EXTEND, scan('event_publications_pkey')))?.statement, 'extend');
  assert.equal(fromLog(log('INSERT INTO audit_events ...', scan('x'))), null);
});

test('automatic vacuum and analyze are taken from the server log', () => {
  const entry = message => JSON.stringify({timestamp: '2026-12-29 14:00:01.250 UTC', backend_type: 'autovacuum worker', message});
  const usage = 'system usage: CPU: user: 0.02 s, system: 0.00 s, elapsed: 1.25 s';
  assert.deepEqual(fromLog(entry('automatic analyze of table "auditflow.public.audit_events"\n' + usage)),
    {kind: 'analyze', at: Date.UTC(2026, 11, 29, 14, 0, 1, 250), table: 'audit_events', elapsedMs: 1250});
  assert.equal(fromLog(entry('automatic vacuum of table "auditflow.public.event_publications": index scans: 1\n' + usage)).kind, 'vacuum');
  assert.equal(fromLog(entry('automatic vacuum of table "auditflow.pg_catalog.pg_class": index scans: 1\n' + usage)), null);
  assert.equal(fromLog('{"message":"checkpoint starting: time"}'), null);
});

// A sample every second. Calls, time, rows and blocks grow from the start of the server.
const table = (dead, estimate) => ({live: 100, dead, modified: 5, estimate, pages: 3, indexPages: 9, vacuums: 0, analyzes: 0});
const sample = (second, batches, done, extra = {}) => ({at: 1000 * second, batches, events: 100 * batches, customers: 16,
  statements: {claim: [done + 5, 20 * done, done, 100 * done], check: [done, 10 * done, done, 0], extend: [done, 3 * done, done, 0], settle: [done, 2 * done, done, 0]},
  tables: {event_publications: table(second, 0)}, sessions: [], connections: 40, ...extra});

test('the time of the workers is split by stage, with and without a backlog', () => {
  const sending = ['demo_enrichment', 'idle in transaction', 'Client', 'ClientRead', 'check', 2];
  const {split} = publication({workers: 2, records: [], toLoader: at => at, samples: [
    sample(0, 0, 0), sample(1, 400, 10), sample(2, 900, 30, {sessions: [sending]}), sample(3, 700, 50, {sessions: [sending]}), sample(4, 0, 60)]});
  // Only from second 1 to 3 did more batches wait than workers could have in hand.
  const b = split.backlog;
  assert.equal(b.seconds, 2);
  assert.equal(b.settledBatches, 40);
  assert.deepEqual(b.stages.claim, {calls: 40, rows: 40, msPerCall: 20, blocksPerCall: 100, workerPercent: 20});
  assert.equal(b.stages.check.workerPercent, 10);
  assert.equal(b.stages.extend.workerPercent, 3);
  assert.equal(b.stages.settle.workerPercent, 2);
  // Two workers had 4 s for 40 batches, and the four statements took 35 ms of each 100 ms.
  assert.deepEqual(b.rest, {msPerBatch: 65, workerPercent: 65});
  assert.deepEqual(b.sessions, [{role: 'demo_enrichment', state: 'idle in transaction', wait: 'Client/ClientRead', statement: 'check', mean: 2}]);
  assert.equal(split.noBacklog.seconds, 2);
  assert.equal(split.noBacklog.settledBatches, 20);
});

test('without a backlog there is nothing to explain', () => {
  const r = publication({workers: 2, records: [], toLoader: at => at, samples: [sample(0, 0, 0), sample(1, 1, 10)]});
  assert.equal(r.split.backlog, null);
  assert.equal(r.split.noBacklog.settledBatches, 10);
});

test('plans are grouped by shape and by the backlog at the time', () => {
  const plan = (at, ms, blocks, shape = 'A') => ({kind: 'plan', statement: 'claim', at, ms, blocks, shape, generic: at > 2000, plan: {n: ms}});
  const r = publication({workers: 2, toLoader: at => at - 500, samples: [sample(0, 0, 0), sample(1, 400, 10), sample(2, 900, 30), sample(3, 0, 50)],
    records: [plan(500, 1, 10), plan(1500, 9, 200), plan(2500, 30, 900), plan(2600, 2, 20, 'B'),
      {kind: 'analyze', at: 2550, table: 'event_publications', elapsedMs: 4}, {kind: 'plan', at: -5000, shape: 'C'}]});
  assert.deepEqual(r.plans.map(({example, ...rest}) => rest), [
    {statement: 'claim', shape: 'A', plans: 3, generic: 1, fromMs: 0, toMs: 2000, batches: [0, 900], ms: {p50: 9, max: 30}, blocks: {p50: 200, max: 900}},
    {statement: 'claim', shape: 'B', plans: 1, generic: 1, fromMs: 2100, toMs: 2100, batches: [900, 900], ms: {p50: 2, max: 2}, blocks: {p50: 20, max: 20}}]);
  assert.deepEqual(r.plans[0].example, {n: 30});
  assert.deepEqual(r.maintenance, [{kind: 'analyze', table: 'event_publications', atMs: 2050, elapsedMs: 4}]);
});

test('the state of the tables is shown at the largest backlog', () => {
  const r = publication({workers: 2, records: [], toLoader: at => at, samples: [sample(0, 0, 0), sample(7, 900, 10, {connections: 71}), sample(8, 20, 90)]});
  assert.equal(r.largest.atMs, 7000);
  assert.equal(r.largest.batches, 900);
  assert.equal(r.largest.tables.event_publications.dead, 7);
  assert.equal(r.mostConnections, 71);
});

test('a backlog of one customer can use only one worker', () => {
  const one = {customers: 1};
  const {split} = publication({workers: 2, records: [], toLoader: at => at,
    samples: [sample(0, 400, 0, one), sample(1, 400, 10, one)]});
  // One worker had 1 s for 10 batches, and the statements took 35 ms of each 100 ms.
  assert.deepEqual(split.backlog.rest, {msPerBatch: 65, workerPercent: 65});
});
