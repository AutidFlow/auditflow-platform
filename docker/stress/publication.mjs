// Explains what the publication queue spends its time on, for DIAGNOSE=1.
// Reads samples of diagnosis.sql and the log of the disposable database. No
// I/O except for the runner, so tests need no stack. claiming.mjs does the
// same for the alerts that wait for delivery and shares the parts for both.
import {createInterface} from 'node:readline';
import {pathToFileURL} from 'node:url';
import {highest, percentile, round, sum} from './percentiles.mjs';

// The statements of PublicationQueue, as diagnosis.sql recognizes them too.
const STATEMENTS = [['claim', /^\s*WITH next AS \(/], ['check', /^\s*WITH locked AS MATERIALIZED/],
  ['extend', /^\s*UPDATE event_publications\s+SET lease_until/], ['settle', /^\s*UPDATE event_publications\s+SET acknowledged_at/]];
// The statement of AlertOutbox that takes the next alerts for delivery.
export const CLAIM_ALERTS = 'claim alerts';
const EXPLAINED = [...STATEMENTS, [CLAIM_ALERTS, /^\s*WITH RECURSIVE waiting AS \(/]];
export const TABLES = ['event_publications', 'audit_events'];
export const ALERT_TABLE = 'alert_history';
// PublicationPublisher has this many threads in each copy of enrichment.
export const WORKERS_PER_COPY = 2;
// With fewer batches for each worker, waiting for the next one is part of normal operation.
const BACKLOG_PER_WORKER = 10;
const one = value => Math.round(value * 10) / 10;

// Values in a condition can name customers or be the token of a claim.
const withoutValues = plan => JSON.parse(JSON.stringify(plan, (key, value) =>
  typeof value === 'string' ? value.replace(/'(?:[^']|'')*'/g, "'...'") : value));

function shapeOf(node) {
  const name = [node['Node Type'], node['Join Type'], node['Index Name'] ?? node['Relation Name']].filter(Boolean).join(' ');
  return node.Plans ? `${name}(${node.Plans.map(shapeOf).join(', ')})` : name;
}

// Only a plan that is made once for all values still has the parameters. A part of
// a statement can also have a number, and the plan names it as what the part returns.
function isGeneric(plan) {
  const text = JSON.stringify(plan);
  const inner = new Set([...text.matchAll(/returns ((?:\$\d+,?)+)/g)].flatMap(([, list]) => list.split(',')));
  return (text.match(/\$\d+/g) ?? []).some(name => !inner.has(name));
}

// One line of the log in JSON. Null for everything that does not explain a queue.
export function fromLog(line) {
  let entry;
  try { entry = JSON.parse(line); } catch { return null; }
  const {message = '', timestamp} = entry;
  const at = Date.parse(timestamp);
  const automatic = /^automatic (vacuum|analyze) of table "[^".]+\.public\.([^"]+)"/.exec(message);
  if (automatic) {
    return {kind: automatic[1], at, table: automatic[2], elapsedMs: round(1000 * /elapsed: ([\d.]+) s/.exec(message)?.[1])};
  }
  const logged = /^duration: ([\d.]+) ms\s+plan:\s*(\{[^]*)$/.exec(message);
  if (!logged) return null;
  const {'Query Text': text, Plan} = JSON.parse(logged[2]);
  const statement = EXPLAINED.find(([, pattern]) => pattern.test(text))?.[0];
  if (!statement) return null;
  const plan = withoutValues(Plan);
  return {kind: 'plan', at, statement, ms: Number(logged[1]), blocks: (Plan['Shared Hit Blocks'] ?? 0) + (Plan['Shared Read Blocks'] ?? 0),
    generic: isGeneric(plan), shape: shapeOf(Plan), plan};
}

// How much a counter grew between pairs of samples. All counters of the database only grow.
const grown = (pairs, read) => sum(pairs.map(([a, b]) => (read(b) ?? 0) - (read(a) ?? 0)));

// What each statement in a field of the samples has cost between pairs of them.
export function statementCosts(pairs, field, more = () => ({})) {
  const costs = {};
  for (const name of new Set(pairs.flatMap(([, b]) => Object.keys(b[field])))) {
    const [calls, ms, rows, blocks] = [0, 1, 2, 3].map(i => grown(pairs, s => s[field][name]?.[i]));
    if (calls) costs[name] = {calls, rows, msPerCall: Math.round(1000 * ms / calls) / 1000, blocksPerCall: round(blocks / calls), ...more(name, ms)};
  }
  return costs;
}

// The mean number of sessions in each state, most first.
export function meanSessions(pairs) {
  const sessions = new Map();
  for (const [, {sessions: list}] of pairs) {
    for (const [role, state, type, event, statement, n] of list) {
      const wait = type ? `${type}/${event}` : null;
      const key = [role, state, wait, statement].join('|');
      const entry = sessions.get(key) ?? sessions.set(key, {role, state, wait, statement, mean: 0}).get(key);
      entry.mean += n / pairs.length;
    }
  }
  return [...sessions.values()].map(s => ({...s, mean: Math.round(s.mean * 100) / 100})).sort((a, b) => b.mean - a.mean);
}

export const spread = values => ({p50: percentile(values.map(v => [v, 1]), 0.5), max: highest(values)});

// Plans of the same statement and shape together. waitingAt says how much waited at a time.
export function groupPlans(records, toLoader, waitingAt, more = () => ({})) {
  return [...Map.groupBy(records, r => r.statement + ' ' + r.shape).values()].map(list => {
    const times = list.map(r => round(toLoader(r.at))), waiting = list.map(r => waitingAt(r.at));
    return {
      statement: list[0].statement, shape: list[0].shape, plans: list.length, generic: list.filter(r => r.generic).length,
      fromMs: -highest(times.map(t => -t)), toMs: highest(times), waiting: [-highest(waiting.map(n => -n)), highest(waiting)],
      ms: spread(list.map(r => r.ms)), blocks: spread(list.map(r => r.blocks)), ...more(list), example: list.reduce((a, b) => b.ms > a.ms ? b : a).plan
    };
  });
}

// The last sample before a time, or the first one.
export const sampleAt = (samples, at) => samples.findLast(s => s.at <= at) ?? samples[0];
export const refreshesOf = (records, tables, toLoader) => records.filter(r => r.kind !== 'plan' && tables.includes(r.table))
  .map(({kind, table, at, elapsedMs}) => ({kind, table, atMs: round(toLoader(at)), elapsedMs}));

// The work between pairs of samples.
function stagesOf(pairs, workers, backlog) {
  if (!pairs.length) return null;
  const elapsed = sum(pairs.map(([a, b]) => b.at - a.at));
  // The batches of one customer are published one after another.
  const available = sum(pairs.map(([a, b]) => (b.at - a.at) * Math.min(workers, a.customers, b.customers)));
  const own = (name, i) => grown(pairs, s => s.statements[name]?.[i]);
  const percent = ms => one(100 * ms / available);
  // Other statements run on the threads that store events.
  const stages = statementCosts(pairs, 'statements', (name, ms) => backlog && STATEMENTS.some(([s]) => s === name) ? {workerPercent: percent(ms)} : {});
  const settledBatches = own('settle', 2);
  const inDatabase = sum(STATEMENTS.map(([name]) => own(name, 1)));
  return {
    seconds: one(elapsed / 1000), settledBatches, stages,
    // Hashing, sending, waiting for Kafka, commits and the way to the database.
    ...backlog && {rest: {msPerBatch: settledBatches ? one((available - inDatabase) / settledBatches) : null, workerPercent: percent(available - inDatabase)}},
    sessions: meanSessions(pairs)
  };
}

export function publication({samples, records, workers, toLoader}) {
  const pairs = samples.slice(1).map((b, i) => [samples[i], b]);
  const waits = pair => pair.every(s => s.batches >= BACKLOG_PER_WORKER * workers);
  const largest = samples.reduce((a, b) => b.batches > a.batches ? b : a);
  const during = records.filter(r => toLoader(r.at) >= 0);
  const plans = groupPlans(during.filter(r => r.kind === 'plan' && r.statement !== CLAIM_ALERTS), toLoader, at => sampleAt(samples, at).batches)
    .map(({waiting, ...p}) => ({...p, batches: waiting}));
  return {
    workers,
    split: {backlog: stagesOf(pairs.filter(waits), workers, true), noBacklog: stagesOf(pairs.filter(p => !waits(p)), workers, false)},
    largest: {atMs: round(toLoader(largest.at)), batches: largest.batches, events: largest.events, customers: largest.customers,
      tables: Object.fromEntries(TABLES.map(table => [table, largest.tables[table]]))},
    mostConnections: highest(samples.map(s => s.connections)),
    maintenance: refreshesOf(during, TABLES, toLoader),
    plans
  };
}

// Standard input is the log of the database. Most of it is not kept.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  for await (const line of createInterface({input: process.stdin})) {
    const record = fromLog(line);
    if (record && (record.kind === 'plan' || [...TABLES, ALERT_TABLE].includes(record.table))) console.log(JSON.stringify(record));
  }
}
