// Explains what the publication queue spends its time on, for DIAGNOSE=1.
// Reads samples of diagnosis.sql and the log of the disposable database. No
// I/O except for the runner, so tests need no stack.
import {createInterface} from 'node:readline';
import {pathToFileURL} from 'node:url';
import {highest, percentile, round, sum} from './percentiles.mjs';

// The statements of PublicationQueue, as diagnosis.sql recognizes them too.
const STATEMENTS = [['claim', /^\s*WITH next AS \(/], ['check', /^\s*WITH locked AS MATERIALIZED/],
  ['settle', /^\s*UPDATE event_publications\s+SET acknowledged_at/]];
export const TABLES = ['event_publications', 'audit_events'];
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

// One line of the log in JSON. Null for everything that does not explain the queue.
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
  const statement = STATEMENTS.find(([, pattern]) => pattern.test(text))?.[0];
  if (!statement) return null;
  const plan = withoutValues(Plan);
  // Only a plan that is made once for all values still has the parameters.
  return {kind: 'plan', at, statement, ms: Number(logged[1]), blocks: (Plan['Shared Hit Blocks'] ?? 0) + (Plan['Shared Read Blocks'] ?? 0),
    generic: /\$\d/.test(JSON.stringify(plan)), shape: shapeOf(Plan), plan};
}

// The work between pairs of samples. All counters of the database only grow.
function stagesOf(pairs, workers, backlog) {
  if (!pairs.length) return null;
  const elapsed = sum(pairs.map(([a, b]) => b.at - a.at));
  // The batches of one customer are published one after another.
  const available = sum(pairs.map(([a, b]) => (b.at - a.at) * Math.min(workers, a.customers, b.customers)));
  const grown = (name, i) => sum(pairs.map(([a, b]) => (b.statements[name]?.[i] ?? 0) - (a.statements[name]?.[i] ?? 0)));
  const names = [...new Set(pairs.flatMap(([, b]) => Object.keys(b.statements)))];
  const percent = ms => one(100 * ms / available);
  const stages = {};
  for (const name of names) {
    const [calls, ms, rows, blocks] = [0, 1, 2, 3].map(i => grown(name, i));
    if (!calls) continue;
    stages[name] = {calls, rows, msPerCall: Math.round(1000 * ms / calls) / 1000, blocksPerCall: round(blocks / calls),
      // Other statements run on the threads that store events.
      ...backlog && STATEMENTS.some(([own]) => own === name) && {workerPercent: percent(ms)}};
  }
  const settledBatches = grown('settle', 2);
  const inDatabase = sum(STATEMENTS.map(([name]) => grown(name, 1)));
  const sessions = new Map();
  for (const [, {sessions: list}] of pairs) {
    for (const [role, state, type, event, statement, n] of list) {
      const wait = type ? `${type}/${event}` : null;
      const key = [role, state, wait, statement].join('|');
      const entry = sessions.get(key) ?? sessions.set(key, {role, state, wait, statement, mean: 0}).get(key);
      entry.mean += n / pairs.length;
    }
  }
  return {
    seconds: one(elapsed / 1000), settledBatches, stages,
    // Hashing, sending, waiting for Kafka, commits and the way to the database.
    ...backlog && {rest: {msPerBatch: settledBatches ? one((available - inDatabase) / settledBatches) : null, workerPercent: percent(available - inDatabase)}},
    sessions: [...sessions.values()].map(s => ({...s, mean: Math.round(s.mean * 100) / 100})).sort((a, b) => b.mean - a.mean)
  };
}

export function publication({samples, records, workers, toLoader}) {
  const pairs = samples.slice(1).map((b, i) => [samples[i], b]);
  const waits = pair => pair.every(s => s.batches >= BACKLOG_PER_WORKER * workers);
  const largest = samples.reduce((a, b) => b.batches > a.batches ? b : a);
  const batchesAt = at => (samples.findLast(s => s.at <= at) ?? samples[0]).batches;
  const during = records.filter(r => toLoader(r.at) >= 0);
  const plans = [...Map.groupBy(during.filter(r => r.kind === 'plan'), r => r.statement + ' ' + r.shape).values()].map(list => {
    const spread = field => ({p50: percentile(list.map(r => [r[field], 1]), 0.5), max: highest(list.map(r => r[field]))});
    const times = list.map(r => round(toLoader(r.at))), waiting = list.map(r => batchesAt(r.at));
    return {
      statement: list[0].statement, shape: list[0].shape, plans: list.length, generic: list.filter(r => r.generic).length,
      fromMs: -highest(times.map(t => -t)), toMs: highest(times), batches: [-highest(waiting.map(n => -n)), highest(waiting)],
      ms: spread('ms'), blocks: spread('blocks'), example: list.reduce((a, b) => b.ms > a.ms ? b : a).plan
    };
  });
  return {
    workers,
    split: {backlog: stagesOf(pairs.filter(waits), workers, true), noBacklog: stagesOf(pairs.filter(p => !waits(p)), workers, false)},
    largest: {atMs: round(toLoader(largest.at)), batches: largest.batches, events: largest.events, customers: largest.customers, tables: largest.tables},
    mostConnections: highest(samples.map(s => s.connections)),
    maintenance: during.filter(r => r.kind !== 'plan').map(({kind, table, at, elapsedMs}) => ({kind, table, atMs: round(toLoader(at)), elapsedMs})),
    plans
  };
}

// Standard input is the log of the database. Most of it is not kept.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  for await (const line of createInterface({input: process.stdin})) {
    const record = fromLog(line);
    if (record && (record.kind === 'plan' || TABLES.includes(record.table))) console.log(JSON.stringify(record));
  }
}
