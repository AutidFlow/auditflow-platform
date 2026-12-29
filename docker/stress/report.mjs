// Scores a measured run inside the loader and prints a summary. The full
// result stays in /tmp/result.json until the runner copies it.
import {readFileSync, writeFileSync} from 'node:fs';
import {settings} from './schedule.mjs';
import {exitCode, score} from './score.mjs';

const read = name => readFileSync('/tmp/' + name, 'utf8');
const rows = name => read(name).split('\n').filter(line => /^[[{]/.test(line)).map(line => JSON.parse(line));
const s = settings(process.env);
const run = JSON.parse(read('run.json'));
const stored = [];
const aside = [];
for (const [kind, ...row] of rows('stages.txt')) (kind === 'stored' ? stored : aside).push(row);
const result = {
  revision: process.env.REVISION, takenAt: new Date(run.startedAtMs).toISOString(), settings: s,
  ...score({settings: s, run, stored, aside, samples: rows('queues.txt'), stats: read('stats.txt'), project: process.env.PROJECT,
    clocks: {before: JSON.parse(read('clock-before.json')), after: JSON.parse(read('clock-after.json'))},
    machine: run.machine, lookups: run.lookups})
};
writeFileSync('/tmp/result.json', JSON.stringify(result, null, 1));

const seconds = ms => ms === null ? 'never' : (ms / 1000).toFixed(2);
const three = w => [w.p50, w.p95, w.p99].map(seconds).join(' / ').padEnd(24);
for (const phase of ['warmup', 'steady', 'burst']) {
  if (!result.all[phase]) continue;
  console.log(`\n${phase === 'steady' ? 'Steady load, scored' : phase === 'warmup' ? 'Warm-up, not scored' : 'Burst, not scored'}. ` +
    'Seconds at p50 / p95 / p99 of events.');
  console.log('customer    events  accepted, first attempt  accepted, schedule       searchable, first attempt  searchable, schedule');
  const lines = phase === 'steady' ? Object.entries(result.customers)
    : ['worst', 'smallest', 'largest'].map(role => [result[role], result.customers[result[role]]]);
  for (const [customer, c] of [...new Map(lines), ['all', result.all]]) {
    const m = c[phase];
    if (m) console.log(customer.padEnd(9), String(m.events).padStart(8), '', three(m.accepted.fromFirstAttempt),
      three(m.accepted.fromSchedule), three(m.searchable.fromFirstAttempt).padEnd(26), three(m.searchable.fromSchedule));
  }
}
if (result.firstMinuteScored) console.log('\nThe scored time includes part of the first minute on an empty database.');
console.log(`\nWorst customer ${result.worst}, smallest ${result.smallest}, largest ${result.largest}.`);
console.log('Unfinished events', JSON.stringify(result.unfinished));
for (const [customer, c] of Object.entries(result.customers)) {
  if (Object.values(c.unfinished).some(Boolean)) console.log(' ', customer, JSON.stringify(c.unfinished));
}
const refused = {};
for (const c of Object.values(result.customers)) for (const [k, n] of Object.entries(c.refusals)) refused[k] = (refused[k] ?? 0) + n;
console.log('Refused attempts', JSON.stringify(refused));
for (const [stage, text] of [['unaccepted', 'to be accepted'], ['unstored', 'to be stored'], ['unpublished', 'to be published']]) {
  const most = result.queues.reduce((a, q) => q[stage].count > a[stage].count ? q : a, result.queues[0]);
  const oldest = result.queues.reduce((a, q) => q[stage].oldestMs > a[stage].oldestMs ? q : a, result.queues[0]);
  if (most) console.log(`Most events waiting ${text}: ${most[stage].count} after ${seconds(most.atMs)} s. ` +
    `Longest wait: ${seconds(oldest[stage].oldestMs)} s, ${oldest[stage].worst?.customer ?? 'nobody'} after ${seconds(oldest.atMs)} s.`);
}
console.log(result.emptyAfterMs === null ? 'The queues did not become empty.'
  : `All queues were empty ${seconds(result.emptyAfterMs)} s after the last scheduled event.`);
console.log(`Clock offsets ${result.clocks.before.offsetMs.toFixed(1)} and ${result.clocks.after.offsetMs.toFixed(1)} ms. ` +
  `Look-ups ${JSON.stringify(result.lookups)}.`);
const {services, samples, ...machine} = result.hardware;
console.log('Machine', JSON.stringify({...machine, samples}));
for (const [name, u] of Object.entries(services)) {
  console.log(`  ${name.padEnd(20)} CPU mean ${u.cpuPercentMean}%, max ${u.cpuPercentMax}%, memory max ${u.memoryMiBMax} MiB`);
}
for (const reason of result.missed) console.log('Limit missed.', reason);
for (const reason of result.unfit) console.log('Unfit to score.', reason);
console.log({pass: 'All limits were met.', missed: 'The limits were missed.', unfit: 'This run cannot be scored.'}[result.verdict]);
process.exitCode = exitCode(result.verdict);
