// Explains what the alerting service spends its time on while alerts wait for
// delivery, for DIAGNOSE=1. The statement that claims the next alerts gets the
// most attention, because one thread runs it for all workers of a copy.
// No I/O, so tests need no stack. publication.mjs reads the log for both.
import {BACKLOG_MS} from './backlog.mjs';
import {round, sum} from './percentiles.mjs';
import {ALERT_TABLE, CLAIM_ALERTS, groupPlans, meanSessions, refreshesOf, sampleAt, spread, statementCosts} from './publication.mjs';

const one = value => Math.round(value * 10) / 10;

// The parts of the statement, as the comment on AlertOutbox.CLAIM describes them.
const STEPS = {waiting: 'waiting', slow: 'drawn', quick: 'drawn', drawn: 'drawn', claimed: 'claimed', taken: 'claimed'};
const cteOf = node => /^CTE (.*)/.exec(node['Subplan Name'])?.[1];

// The time of each step without the steps inside it, how often it ran, and how many alerts
// it read. A scan reports the mean of its runs, for the rows that it kept and that it dropped.
function stepsOf(plan) {
  const steps = Object.fromEntries(['waiting', 'drawn', 'claimed', 'suppressed', 'rest'].map(name => [name, {ms: 0, runs: 0, alertsRead: 0}]));
  const ctes = [], scans = [];
  const walk = (node, outer) => {
    const cte = cteOf(node), runs = node['Actual Loops'], ms = node['Actual Total Time'] * runs;
    const step = STEPS[cte] ?? (/^SubPlan /.test(node['Subplan Name']) ? 'suppressed' : outer ?? 'rest');
    if (cte || step !== outer) {
      steps[step].ms += ms;
      steps[step].runs = Math.max(steps[step].runs, runs);
      if (cte) ctes.push({name: cte, ms});
      else if (outer) steps[outer].ms -= ms;
    }
    if (node['CTE Name']) scans.push({name: node['CTE Name'], step, ms});
    if (node['Relation Name'] === ALERT_TABLE && node['Node Type'].endsWith('Scan')) {
      steps[step].alertsRead += runs * (node['Actual Rows'] + (node['Rows Removed by Filter'] ?? 0) + (node['Rows Removed by Index Recheck'] ?? 0));
    }
    for (const child of node.Plans ?? []) walk(child, step);
  };
  walk(plan);
  // The plan lists these parts beside each other, but one runs when another asks for its rows.
  // Its time is then in that scan too.
  for (const {name, ms} of ctes) {
    const asking = scans.filter(s => s.name === name).sort((a, b) => b.ms - a.ms)[0];
    if (asking) steps[asking.step].ms -= ms;
  }
  for (const step of Object.values(steps)) step.ms = Math.max(0, one(step.ms));
  return steps;
}

function stepSpread(records) {
  const all = records.map(r => stepsOf(r.plan));
  return {
    alertsRead: spread(all.map(steps => sum(Object.values(steps).map(s => s.alertsRead)))),
    steps: Object.fromEntries(Object.keys(all[0]).map(name => [name,
      Object.fromEntries(['ms', 'runs', 'alertsRead'].map(field => [field, spread(all.map(steps => steps[name][field]))]))]))
  };
}

function partOf(pairs, copies) {
  if (!pairs.length) return null;
  const elapsed = sum(pairs.map(([a, b]) => b.at - a.at));
  return {
    seconds: one(elapsed / 1000),
    // One thread of each copy claims, and the statement keeps it busy for this share of the time.
    statements: statementCosts(pairs, 'alertStatements', (name, ms) => name === CLAIM_ALERTS ? {claimerPercent: one(100 * ms / elapsed / copies)} : {}),
    sessions: meanSessions(pairs).filter(s => s.role === 'demo_alerting')
  };
}

export function claiming({samples, records, copies, toLoader}) {
  const pairs = samples.slice(1).map((b, i) => [samples[i], b]);
  const waits = pair => pair.every(s => s.alerts.oldestMs > BACKLOG_MS);
  const largest = samples.reduce((a, b) => b.alerts.due > a.alerts.due ? b : a);
  const during = records.filter(r => toLoader(r.at) >= 0);
  return {
    split: {waiting: partOf(pairs.filter(waits), copies), notWaiting: partOf(pairs.filter(p => !waits(p)), copies)},
    largest: {atMs: round(toLoader(largest.at)), ...largest.alerts, oldestMs: round(largest.alerts.oldestMs), table: largest.tables[ALERT_TABLE]},
    refreshes: refreshesOf(during, [ALERT_TABLE], toLoader),
    plans: groupPlans(during.filter(r => r.statement === CLAIM_ALERTS), toLoader, at => sampleAt(samples, at).alerts.due, stepSpread)
      .map(({waiting, ...p}) => ({...p, due: waiting}))
  };
}
