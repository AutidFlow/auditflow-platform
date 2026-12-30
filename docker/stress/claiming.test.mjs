import assert from 'node:assert/strict';
import test from 'node:test';
import {claiming} from './claiming.mjs';
import {fromLog, publication} from './publication.mjs';

const CLAIM = 'WITH RECURSIVE waiting AS (\n    (SELECT customer_id, next_attempt_at FROM alert_history ...';
const node = (type, rows, loops, ms, extra = {}, ...plans) =>
  ({'Node Type': type, 'Actual Rows': rows, 'Actual Loops': loops, 'Actual Total Time': ms, ...extra, ...plans.length && {Plans: plans}});
const alerts = (type, index, rows, loops, ms, extra) => node(type, rows, loops, ms, {'Relation Name': 'alert_history', 'Index Name': index, ...extra});

const part = (name, type, rows, loops, ms, ...plans) => node(type, rows, loops, ms, {'Subplan Name': `CTE ${name}`, 'Parent Relationship': 'InitPlan'}, ...plans);
const from = (name, rows, ms) => node('CTE Scan', rows, 1, ms, {'CTE Name': name});

// The plan of PostgreSQL 16.16 for the waiting alerts of 100 customers, shortened. It looks once for each customer.
const claimPlan = (customers = 100) => node('Nested Loop', 8, 1, 4, {'Shared Hit Blocks': 700, 'Shared Read Blocks': 20},
  part('waiting', 'Recursive Union', customers, 1, 1,
    alerts('Index Only Scan', 'idx_alert_history_waiting', 1, 1, 0.02),
    node('Limit', 1, customers, 0.004, {}, alerts('Index Only Scan', 'idx_alert_history_waiting', 1, customers, 0.003))),
  part('slow', 'Limit', 0, 1, 0.1, from('waiting', 1, 0.03)),
  part('quick', 'Limit', 8, 1, 1.5, from('waiting', customers, 1.1), node('Seq Scan', customers, 1, 0.02, {'Relation Name': 'alert_turns', Filter: '(free_at <= now())'})),
  part('drawn', 'Nested Loop', 8, 1, 2, from('slow', 0, 0.1), from('quick', 8, 1.5), alerts('Index Scan', 'idx_alert_history_waiting', 1, 8, 0.005)),
  part('claimed', 'ModifyTable', 8, 1, 2.8, from('drawn', 8, 2), alerts('Index Scan', 'alert_history_pkey', 1, 8, 0.01)),
  part('taken', 'ModifyTable', 8, 1, 3.2, from('claimed', 8, 2.8)),
  from('claimed', 8, 0.01), from('taken', 8, 3.2),
  node('Index Scan', 1, 8, 0.03, {'Relation Name': 'audit_events', 'Index Name': 'audit_events_pkey', Filter: '(evidence_key = $1)'}),
  node('Aggregate', 1, 8, 0.05, {'Subplan Name': 'SubPlan 9'},
    alerts('Index Scan', 'idx_alert_history_customer_rule', 0, 8, 0.04, {'Rows Removed by Filter': 94, Filter: "(triggered_at >= $10)"})));
const log = (query, plan, ms, second = 1) => JSON.stringify({timestamp: `2026-12-29 14:00:0${second}.250 UTC`, user: 'demo_alerting',
  message: `duration: ${ms} ms  plan:\n${JSON.stringify({'Query Text': query, Plan: plan})}`});
const AT = Date.UTC(2026, 11, 29, 14);

const table = second => ({live: 100, dead: 5, estimate: 0, modified: second});
const sample = (second, due, oldestMs, claims, extra = {}) => ({at: AT + 1000 * second, batches: 0, events: 0, customers: 0, statements: {},
  alerts: {pending: due + 3, due, customers: Math.min(due, 16), oldestMs},
  alertStatements: {'claim alerts': [claims, 50 * claims, 8 * claims, 700 * claims], 'settle alert': [8 * claims, claims, 8 * claims, 9]},
  tables: {alert_history: table(second)}, sessions: [], connections: 40, ...extra});
const explain = (samples, records = []) => claiming({samples, records, copies: 1, toLoader: at => at - AT});

test('a plan of the claim is taken from the server log', () => {
  const p = fromLog(log(CLAIM, claimPlan(), 182.5));
  assert.deepEqual([p.kind, p.statement, p.ms, p.blocks, p.generic], ['plan', 'claim alerts', 182.5, 720, true]);
  assert.ok(!/Query Text|RECURSIVE/.test(JSON.stringify(p)));
  // $10 is a result inside the statement and not a value from outside.
  const inner = node('Result', 1, 1, 1, {'Subplan Name': 'InitPlan 4 (returns $10)', Filter: '(triggered_at >= $10)'});
  assert.equal(fromLog(log(CLAIM, inner, 1)).generic, false);
});

test('the time of the claim is split by its steps, with the alerts that each one read', () => {
  const {plans: [p]} = explain([sample(0, 0, 0, 0), sample(1, 1500, 4000, 1)], [fromLog(log(CLAIM, claimPlan(), 182.5))]);
  assert.deepEqual([p.plans, p.generic, p.fromMs, p.due], [1, 1, 1250, [1500, 1500]]);
  // One of each customer, and none for the other 1,400 that wait.
  assert.deepEqual(p.alertsRead, {p50: 101 + 8 + 8 + 752, max: 101 + 8 + 8 + 752});
  const step = name => [p.steps[name].ms.max, p.steps[name].alertsRead.max, p.steps[name].runs.max];
  assert.deepEqual(step('waiting'), [1, 101, 1]);
  assert.deepEqual(step('drawn'), [1, 8, 1]);
  assert.deepEqual(step('claimed'), [1.2, 8, 1]);
  assert.deepEqual(step('suppressed'), [0.4, 752, 8]);
  // Reading the events and checking their evidence.
  assert.deepEqual(step('rest'), [0.4, 0, 1]);
  assert.equal(p.example['Node Type'], 'Nested Loop');
});

test('a claim that finds nothing has no steps that ran', () => {
  const idle = node('Nested Loop', 0, 1, 0.1, {}, part('claimed', 'ModifyTable', 0, 0, 0), part('drawn', 'Limit', 0, 1, 0.05));
  const {plans: [p]} = explain([sample(0, 0, 0, 0), sample(1, 0, 0, 1)], [fromLog(log(CLAIM, idle, 0.1))]);
  assert.deepEqual([p.steps.waiting.runs.max, p.steps.claimed.runs.max, p.alertsRead.max], [0, 0, 0]);
});

test('the statements of alerting are split by whether alerts waited', () => {
  const busy = {sessions: [['demo_alerting', 'active', null, null, 'claim alerts', 1], ['demo_enrichment', 'active', null, null, 'check', 2]]};
  const r = explain([sample(0, 0, 0, 0), sample(1, 900, 3000, 10), sample(2, 950, 4000, 26, busy), sample(3, 2, 40, 30)]);
  const {waiting, notWaiting} = r.split;
  // Only from second 1 to 2 had an alert been due for more than two seconds at both ends.
  assert.equal(waiting.seconds, 1);
  assert.deepEqual(waiting.statements['claim alerts'], {calls: 16, rows: 128, msPerCall: 50, blocksPerCall: 700, claimerPercent: 80});
  assert.equal(waiting.statements['settle alert'].claimerPercent, undefined);
  assert.deepEqual(waiting.sessions, [{role: 'demo_alerting', state: 'active', wait: null, statement: 'claim alerts', mean: 1}]);
  assert.equal(notWaiting.seconds, 2);
  assert.deepEqual([r.largest.atMs, r.largest.due, r.largest.table.modified], [2000, 950, 2]);
});

test('without waiting alerts there is still a result', () => {
  const r = explain([sample(0, 0, 0, 0), sample(1, 1, 30, 4)]);
  assert.equal(r.split.waiting, null);
  assert.equal(r.split.notWaiting.statements['claim alerts'].calls, 4);
  assert.deepEqual(r.plans, []);
});

test('the refresh times of alert_history are listed, and nothing of alerting counts as publication', () => {
  const refresh = (second, table) => fromLog(JSON.stringify({timestamp: `2026-12-29 14:00:0${second}.000 UTC`,
    message: `automatic analyze of table "auditflow.public.${table}"\nsystem usage: CPU: user: 0.02 s, system: 0.00 s, elapsed: 0.25 s`}));
  const samples = [sample(0, 0, 0, 0), sample(5, 0, 0, 9)];
  const records = [refresh(2, 'alert_history'), refresh(3, 'audit_events'), fromLog(log(CLAIM, claimPlan(), 182.5))];
  assert.deepEqual(explain(samples, records).refreshes, [{kind: 'analyze', table: 'alert_history', atMs: 2000, elapsedMs: 250}]);
  const queue = publication({samples, records, workers: 2, toLoader: at => at - AT});
  assert.deepEqual([queue.plans, queue.maintenance.map(m => m.table)], [[], ['audit_events']]);
});
