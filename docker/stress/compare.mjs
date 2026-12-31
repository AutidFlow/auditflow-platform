// Compares the saved results of repeated runs. series.sh pipes them in, one
// line for each run: configuration, number, exit code and result.json. No I/O
// except for that, so tests need no stack.
import {createInterface} from 'node:readline';
import {pathToFileURL} from 'node:url';
import {highest, sum} from './percentiles.mjs';

const seconds = ms => ms === Infinity ? 'never' : (ms / 1000).toFixed(2);
const plain = n => String(Math.round(n));
// Each figure is the one of the slowest customer, or of the whole run.
const COLUMNS = [
  ['started', 'first sent p95 s', seconds], ['accepted', 'accepted p95 s', seconds], ['searchable', 'searchable p95 s', seconds],
  ['published', 'stored to published p95 s', seconds], ['delivered', 'alert p95 s', seconds],
  ['lostStarted', 'first sent p95 s, copy lost', seconds], ['lostSearchable', 'searchable p95 s, copy lost', seconds],
  ['lostDelivered', 'alert p95 s, copy lost', seconds],
  ['waiting', 'most unpublished', plain], ['oldest', 'oldest unpublished s', seconds],
  ['drained', 'burst drained after s', seconds], ['empty', 'empty after s', seconds], ['unfinished', 'unfinished', plain], ['refused', 'refused', plain],
  ['database', 'PostgreSQL CPU %', plain]
];

const never = ms => ms ?? Infinity;

// The rules that decide what a result means. They stand beside every figure and every verdict.
export const describe = rules => rules ? `loss ${rules.loss}, database ${rules.databaseMemoryMb} MB, ` +
  `customer ${rules.customerEventsPerSecond}/s and ${rules.customerBurst} at once, ${rules.qualification ? 'all agreed limits' : 'limits of the steady load only'}` : 'unknown';

export function figures(r) {
  const customers = Object.values(r.customers);
  const slowest = (list, of) => list.length ? highest(list.map(c => never(of(c.steady)))) : undefined;
  const steady = customers.filter(c => c.steady);
  const healthy = Object.values(r.delivery?.customers ?? {}).filter(c => c.receiver === 'healthy' && c.steady);
  const started = r.judged?.[0]?.worst.firstSent;
  // The judged parts of the time in which a copy was lost, by their name.
  const lost = (r.judged ?? []).filter(j => j.name.endsWith(' was lost'));
  const slowestLoss = figure => lost.some(j => j.worst[figure]) ? highest(lost.filter(j => j.worst[figure]).map(j => never(j.worst[figure].p95))) : undefined;
  return {
    started: started && never(started.p95),
    lostStarted: slowestLoss('firstSent'), lostSearchable: slowestLoss('searchable'), lostDelivered: slowestLoss('delivered'),
    accepted: slowest(steady, m => m.accepted.fromFirstAttempt.p95), searchable: slowest(steady, m => m.searchable.fromFirstAttempt.p95),
    published: slowest(steady, m => m.storedToPublished.p95), delivered: slowest(healthy, m => m.delivered.fromFirstAttempt.p95),
    waiting: highest(r.queues.map(q => q.unpublished.count)), oldest: highest(r.queues.map(q => q.unpublished.oldestMs)),
    // Of the slowest queue. An older result has no such record.
    drained: r.drain?.after === 'burst' ? highest(Object.values(r.drain.queues).map(q => never(q.afterMs))) : undefined,
    empty: never(r.emptyAfterMs), unfinished: r.unfinished.total,
    refused: sum(customers.flatMap(c => Object.values(c.refusals))), database: r.hardware.services.postgres?.cpuPercentMean
  };
}

export function spread(values) {
  const sorted = [...values].sort((a, b) => a === b ? 0 : a - b);
  const middle = sorted.length / 2;
  const median = Number.isInteger(middle) ? (sorted[middle - 1] + sorted[middle]) / 2 : sorted[Math.floor(middle)];
  return {median, low: sorted[0], high: sorted.at(-1)};
}

export function compare(runs) {
  const excluded = [];
  const used = Map.groupBy(runs.filter(r => r.result), r => r.name);
  const settingsOf = own => [...new Set(own.map(r => JSON.stringify(r.result.settings)))];
  const mixed = [...used].filter(([, own]) => settingsOf(own).length > 1).map(([name]) => name);
  const same = [...Map.groupBy([...used.keys()].filter(name => !mixed.includes(name)), name => settingsOf(used.get(name))[0]).values()]
    .filter(names => names.length > 1);
  const rows = [...Map.groupBy(runs, r => r.name)].map(([name, own]) => {
    // Anything but met and missed limits says nothing about the speed.
    const scored = own.filter(r => r.result && [0, 3].includes(r.exit));
    for (const r of own.filter(r => !scored.includes(r))) {
      const reason = !r.result ? 'no result' : r.exit === 4 ? r.result.unfit.join(', ') : 'a check failed';
      excluded.push(`${name}, run ${r.n}: exit ${r.exit}, ${reason}`);
    }
    // Figures of different loads have no common median.
    const all = mixed.includes(name) ? [] : scored.map(r => figures(r.result));
    const column = key => all.map(f => f[key]).filter(v => v !== undefined);
    return {name, rules: [...new Set(own.filter(r => r.result).map(r => describe(r.result.rules)))].join(' or ') || 'unknown', runs: own.length, scored: scored.length, met: scored.filter(r => r.exit === 0).length,
      notes: [...new Set(scored.flatMap(r => r.result.notes))],
      figures: Object.fromEntries(COLUMNS.map(([key]) => [key, column(key).length ? spread(column(key)) : null]))};
  });
  return {rows, excluded, mixed, same, revisions: [...new Set(runs.filter(r => r.result).map(r => r.result.revision))]};
}

function print({rows, excluded, mixed, same, revisions}) {
  const cell = (value, text) => value === null ? '-' : value.low === value.high ? text(value.median)
    : `${text(value.median)} (${text(value.low)} to ${text(value.high)})`;
  const used = COLUMNS.filter(([key]) => rows.some(r => r.figures[key]));
  const lines = [['configuration', 'scored', 'met', ...used.map(([, title]) => title)],
    ...rows.map(r => [r.name, `${r.scored} of ${r.runs}`, String(r.met), ...used.map(([key, , text]) => cell(r.figures[key], text))])];
  const widths = lines[0].map((_, i) => highest(lines.map(l => l[i].length)));
  const row = cells => `| ${cells.map((c, i) => c.padEnd(widths[i])).join(' | ')} |`;
  console.log('Median and range of the scored runs. Times are those of the slowest customer.\n');
  console.log(row(lines[0]));
  console.log(row(widths.map(w => '-'.repeat(w))));
  for (const l of lines.slice(1)) console.log(row(l));
  console.log(`\nRevision ${revisions.join(' and ') || 'unknown'}.${revisions.length > 1 ? ' These runs do not compare one build.' : ''}`);
  console.log('Rules of each configuration:');
  for (const r of rows) console.log(`  ${r.name}: ${r.rules}`);
  for (const r of rows) for (const note of r.notes) console.log(`${r.name}: ${note}`);
  for (const names of same) console.log(`${names.join(' and ')} used the same settings.`);
  for (const name of mixed) console.log(`${name}: no figures, because its runs used different settings.`);
  for (const line of excluded) console.log('Left out.', line);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const runs = [];
  for await (const line of createInterface({input: process.stdin})) {
    const [name, n, exit, ...json] = line.split('\t');
    runs.push({name, n: Number(n), exit: Number(exit), result: json.join('\t') ? JSON.parse(json.join('\t')) : null});
  }
  if (!runs.length) throw Error('There are no saved runs');
  const table = compare(runs);
  print(table);
  if (table.mixed.length) process.exitCode = 1;
}
