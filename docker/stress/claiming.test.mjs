import assert from 'node:assert/strict';
import test from 'node:test';
import {claiming} from './claiming.mjs';
import {fromLog, publication} from './publication.mjs';

const CLAIM = 'WITH oldest AS (\n    SELECT DISTINCT ON (customer_id) alert_id\n    FROM alert_history ...';
const node = (type, rows, loops, ms, extra = {}, ...plans) =>
  ({'Node Type': type, 'Actual Rows': rows, 'Actual Loops': loops, 'Actual Total Time': ms, ...extra, ...plans.length && {Plans: plans}});
const alerts = (type, index, rows, loops, ms, extra) => node(type, rows, loops, ms, {'Relation Name': 'alert_history', 'Index Name': index, ...extra});

// The plan of PostgreSQL 16.16 for 1,500 waiting alerts of 16 customers and no statistics, shortened.
// It sorts all waiting alerts again for each of them.
const slowPlan = (waiting = 1500) => node('Nested Loop', 8, 1, 182, {'Shared Hit Blocks': 700, 'Shared Read Blocks': 20},
  node('Limit', 8, 1, 180.8, {'Subplan Name': 'CTE drawn', 'Parent Relationship': 'InitPlan'},
    node('Sort', 8, 1, 180.7, {}, node('Nested Loop', 16, 1, 180.6, {},
      alerts('Index Scan', 'idx_alert_history_pending', waiting, 1, 0.3, {'Rows Removed by Filter': 0}),
      node('Unique', 16, waiting, 180 / waiting, {}, node('Sort', waiting, waiting, 0.04, {},
        alerts('Index Scan', 'idx_alert_history_pending', waiting, 1, 0.4, {'Rows Removed by Filter': 93, Filter: "((customer_id)::text <> ALL (($1)::text[]))"})))))),
  node('ModifyTable', 8, 1, 181.2, {'Subplan Name': 'CTE claimed', 'Relation Name': 'alert_history'},
    alerts('Index Scan', 'alert_history_pkey', 1, 8, 0.01)),
  node('CTE Scan', 8, 1, 181.3, {'CTE Name': 'claimed'}),
  node('Index Scan', 1, 8, 0.03, {'Relation Name': 'audit_events', 'Index Name': 'audit_events_pkey'}),
  node('Aggregate', 1, 8, 0.05, {'Subplan Name': 'SubPlan 5'},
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
  const p = fromLog(log(CLAIM, slowPlan(), 182.5));
  assert.deepEqual([p.kind, p.statement, p.ms, p.blocks, p.generic], ['plan', 'claim alerts', 182.5, 720, true]);
  assert.ok(!/Query Text|DISTINCT/.test(JSON.stringify(p)));
  // $10 is a result inside the statement and not a value from outside.
  const inner = node('Result', 1, 1, 1, {'Subplan Name': 'InitPlan 4 (returns $10)', Filter: '(triggered_at >= $10)'});
  assert.equal(fromLog(log(CLAIM, inner, 1)).generic, false);
});

test('the time of the claim is split by its steps, with the alerts that each one read', () => {
  const {plans: [p]} = explain([sample(0, 0, 0, 0), sample(1, 1500, 4000, 1)], [fromLog(log(CLAIM, slowPlan(), 182.5))]);
  assert.deepEqual([p.plans, p.generic, p.fromMs, p.due], [1, 1, 1250, [1500, 1500]]);
  assert.deepEqual(p.alertsRead, {p50: 1500 + 1593 + 8 + 752, max: 1500 + 1593 + 8 + 752});
  const step = name => [p.steps[name].ms.max, p.steps[name].alertsRead.max, p.steps[name].runs.max];
  // The oldest alert of each customer was looked for 1,500 times.
  assert.deepEqual(step('oldest'), [180, 1593, 1500]);
  assert.deepEqual(step('drawn'), [0.8, 1500, 1]);
  assert.deepEqual(step('claimed'), [0.4, 8, 1]);
  assert.deepEqual(step('suppressed'), [0.4, 752, 8]);
  // Reading the events and checking their evidence.
  assert.deepEqual(step('rest'), [0.4, 0, 1]);
  assert.equal(p.example['Node Type'], 'Nested Loop');
});

test('a claim that finds nothing has no steps that ran', () => {
  const idle = node('Nested Loop', 0, 1, 0.1, {}, node('Limit', 0, 1, 0.05, {'Subplan Name': 'CTE drawn'}, node('Unique', 0, 0, 0)));
  const {plans: [p]} = explain([sample(0, 0, 0, 0), sample(1, 0, 0, 1)], [fromLog(log(CLAIM, idle, 0.1))]);
  assert.deepEqual([p.steps.oldest.runs.max, p.steps.claimed.runs.max, p.alertsRead.max], [0, 0, 0]);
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
  const records = [refresh(2, 'alert_history'), refresh(3, 'audit_events'), fromLog(log(CLAIM, slowPlan(), 182.5))];
  assert.deepEqual(explain(samples, records).refreshes, [{kind: 'analyze', table: 'alert_history', atMs: 2000, elapsedMs: 250}]);
  const queue = publication({samples, records, workers: 2, toLoader: at => at - AT});
  assert.deepEqual([queue.plans, queue.maintenance.map(m => m.table)], [[], ['audit_events']]);
});
