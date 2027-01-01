// Compares the saved results of repeated runs. series.sh pipes them in, one
// line for each run: configuration, number, exit code and result.json. No I/O
// except for that, so tests need no stack.
import {createInterface} from 'node:readline';
import {pathToFileURL} from 'node:url';
import {LAST_ACCEPT_MS, RETRY_PERCENT} from './judge.mjs';
import {LOSS_RULES} from './losses.mjs';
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

// A run of the collector has one customer and its own limits, so it has a table of its own.
const COLLECTOR_COLUMNS = [
  ['accepted', 'row to accepted p95 s', seconds], ['searchable', 'row to searchable p95 s', seconds], ['stored', 'accepted to searchable p95 s', seconds],
  ['waitingRows', 'most rows waiting', plain], ['caughtUp', 'caught up after a stop in s', seconds], ['capacity', 'most rows/s', plain]
];
const columnsOf = row => row.tool === 'collector' ? COLLECTOR_COLUMNS : COLUMNS;

const never = ms => ms ?? Infinity;

// Nobody has agreed to these limits of a qualification, nor to a load above the steady rate. A pass has to say so.
const AGREED_RATE = 5000;
const WORKING_VALUES = `repeated attempts at most ${RETRY_PERCENT.steady}% in steady load and ${RETRY_PERCENT.burst}% in the burst, ` +
  `acceptance at most ${LAST_ACCEPT_MS / 1000} s after the first attempt, at most half of the auditors' requests refused again, ` +
  'the first two without the first two minutes and the batches that a loss affected';

// The rules that decide what a result means. They stand beside every figure and every verdict.
export const describe = rules => rules ? `loss ${rules.loss}, database ${rules.databaseMemoryMb} MB, ` +
  `customer ${rules.customerEventsPerSecond}/s and ${rules.customerBurst} at once, ${rules.qualification ? `all limits of the qualification (working values, not agreed: ${WORKING_VALUES})` : 'limits of the steady load only'}` : 'unknown';

const describeCollector = s => `${s.rate} rows/s, 95% searchable within ${s.limits.searchMs / 1000} s of acceptance, pages of ${s.pageRows} rows every ${s.pollMs / 1000} s, ` +
  (s.qualification ? 'all limits of the qualification' : 'limits as set');

// Only the alerts of healthy receivers are judged, so the others stand beside the rules. One customer is unapproved in every run.
function faulty(receivers) {
  const runs = [];
  for (const [customer, kind] of Object.entries(receivers).filter(([, kind]) => kind !== 'unapproved').sort(([a], [b]) => a.localeCompare(b, 'en', {numeric: true}))) {
    const last = runs.at(-1), n = Number(customer.replace(/^\D+/, ''));
    if (last?.kind === kind && last.n === n - 1) Object.assign(last, {to: customer, n});
    else runs.push({kind, from: customer, to: customer, n});
  }
  return runs.map(({kind, from, to}) => `${from === to ? from : `${from} to ${to}`} (${kind})`).join(', ');
}
function rulesOf(r) {
  if (r.tool === 'collector') return describeCollector(r.settings);
  const notJudged = faulty(r.settings.delivery?.receivers ?? {});
  const headroom = r.rules?.qualification && r.settings.rate > AGREED_RATE ? `, ${r.settings.rate} events/s as a working value for the headroom` : '';
  return describe(r.rules) + headroom + (notJudged && `, but alerts not judged for ${notJudged}`);
}

function collectorFigures({phases: {steady}, most, catchUp, capacityRowsPerSecond}) {
  return {accepted: never(steady.accepted.p95), searchable: never(steady.searchable.p95), stored: never(steady.storedAfterAccepted.p95),
    waitingRows: most.waitingRows, caughtUp: catchUp ? never(catchUp.ms) : undefined, capacity: capacityRowsPerSecond ?? undefined};
}

export function figures(r) {
  if (r.tool === 'collector') return collectorFigures(r);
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

// The codes that are a verdict, as score.mjs and collector-score.mjs give them.
const VERDICTS = {0: 'pass', 3: 'missed', 4: 'unfit'};
const none = list => Array.isArray(list) && list.length === 0;
// Whether everything arrived. If not, the runner has skipped the final checks, and no rule allows that.
const finished = r => r.tool === 'collector' ? r.unfinished === 0 && r.unpublished === 0
  : r.unfinished?.total === 0 && Number.isFinite(r.emptyAfterMs) && (!r.settings.delivery || r.delivery?.waiting === 0);
const met = (r, {verdict, missed, unfit}) => verdict === 'pass' && none(missed) && none(unfit) && finished(r) && (r.tool !== 'collector' || none(r.violations));

// How the exit code of a run and its result contradict each other, or null. Such a run counts nowhere.
function contradiction({exit, result: r}) {
  const verdict = VERDICTS[exit];
  if (!verdict || !r) return null;
  if (r.verdict !== verdict) return `its result says ${r.verdict}`;
  if (r.lossRules && r.lossRules[r.rules?.loss]?.verdict !== verdict) return 'its result says something else for the rule that was chosen';
  return verdict === 'pass' && !met(r, r) ? 'its result does not show that it met all limits' : null;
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
    const scored = own.filter(r => r.result && [0, 3].includes(r.exit) && !contradiction(r));
    for (const r of own.filter(r => !scored.includes(r))) {
      const wrong = contradiction(r);
      const reason = !r.result ? 'no result' : wrong ? 'but ' + wrong : r.exit === 4 ? r.result.unfit.join(', ') : 'a check failed';
      excluded.push(`${name}, run ${r.n}: exit ${r.exit}, ${reason}`);
    }
    // Figures of different loads have no common median.
    const all = mixed.includes(name) ? [] : scored.map(r => figures(r.result));
    const column = key => all.map(f => f[key]).filter(v => v !== undefined && v !== null);
    const tool = own.find(r => r.result)?.result.tool ?? 'platform';
    // Relaxed is the agreed rule for a lost copy. Both are applied to the same runs, to show what it allows. A run
    // can be unfit with one rule and scored with the other. A failed check counts for neither.
    const either = own.filter(r => r.result?.lossRules && VERDICTS[r.exit] && !contradiction(r)).map(r => r.result);
    return {name, tool, rules: [...new Set(own.filter(r => r.result).map(r => rulesOf(r.result)))].join(' or ') || 'unknown', runs: own.length, scored: scored.length, met: scored.filter(r => r.exit === 0).length,
      lossRules: either.length ? Object.fromEntries(LOSS_RULES.map(loss => [loss, either.filter(r => met(r, r.lossRules[loss])).length])) : null,
      notes: [...new Set(scored.flatMap(r => r.result.notes ?? []))],
      figures: Object.fromEntries(columnsOf({tool}).map(([key]) => [key, column(key).length ? spread(column(key)) : null]))};
  });
  return {rows, excluded, mixed, same, revisions: [...new Set(runs.filter(r => r.result).map(r => r.result.revision))]};
}

function table(rows) {
  const cell = (value, text) => value === null ? '-' : value.low === value.high ? text(value.median)
    : `${text(value.median)} (${text(value.low)} to ${text(value.high)})`;
  const used = columnsOf(rows[0]).filter(([key]) => rows.some(r => r.figures[key]));
  const lines = [['configuration', 'scored', 'met', ...used.map(([, title]) => title)],
    ...rows.map(r => [r.name, `${r.scored} of ${r.runs}`, String(r.met), ...used.map(([key, , text]) => cell(r.figures[key], text))])];
  const widths = lines[0].map((_, i) => highest(lines.map(l => l[i].length)));
  const row = cells => `| ${cells.map((c, i) => c.padEnd(widths[i])).join(' | ')} |`;
  return [lines[0], widths.map(w => '-'.repeat(w)), ...lines.slice(1)].map(row).join('\n');
}

function print({rows, excluded, mixed, same, revisions}) {
  const [platform, collector] = ['platform', 'collector'].map(tool => rows.filter(r => r.tool === tool));
  if (platform.length) console.log('Median and range of the scored runs. Times are those of the slowest customer.\n\n' + table(platform));
  if (collector.length) console.log(`${platform.length ? '\n' : ''}Median and range of the scored runs of one MySQL collector.\n\n` + table(collector));
  console.log(`\nRevision ${revisions.join(' and ') || 'unknown'}.${revisions.length > 1 ? ' These runs do not compare one build.' : ''}`);
  console.log('Rules of each configuration:');
  for (const r of rows) console.log(`  ${r.name}: ${r.rules}`);
  const lost = rows.filter(r => r.lossRules);
  if (lost.length) console.log('Runs that met all limits with either rule for a lost copy, from the same measurements:');
  for (const r of lost) console.log(`  ${r.name}: ${LOSS_RULES.map(loss => `${r.lossRules[loss]} of ${r.runs} with ${loss}`).join(', ')}`);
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
