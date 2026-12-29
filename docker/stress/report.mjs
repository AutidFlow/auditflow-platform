// Scores a measured run inside the loader and prints a summary. The full
// result stays in /tmp/result.json until the runner copies it.
import {existsSync, readFileSync, writeFileSync} from 'node:fs';
import {settings} from './schedule.mjs';
import {exitCode, score} from './score.mjs';

const read = name => readFileSync('/tmp/' + name, 'utf8');
const rows = name => read(name).split('\n').filter(line => /^[[{]/.test(line)).map(line => JSON.parse(line));
const s = settings(process.env);
const run = JSON.parse(read('run.json'));
const stored = [];
const aside = [];
for (const [kind, ...row] of rows('stages.txt')) (kind === 'stored' ? stored : aside).push(row);
const deliveries = s.delivery && {
  alerts: rows('alerts.txt'), receipts: rows('receipts.txt'),
  receiverClocks: {before: JSON.parse(read('receiver-clock-before.json')), after: JSON.parse(read('receiver-clock-after.json'))}
};
const optional = name => existsSync('/tmp/' + name);
const result = {
  revision: process.env.REVISION, takenAt: new Date(run.startedAtMs).toISOString(), settings: s,
  ...score({settings: s, run, stored, aside, samples: rows('queues.txt'), stats: read('stats.txt'), project: process.env.PROJECT,
    clocks: {before: JSON.parse(read('clock-before.json')), after: JSON.parse(read('clock-after.json'))},
    machine: run.machine, lookups: run.lookups, ...deliveries,
    // The reader leaves its file only when all its checks passed.
    reader: optional('reader.json') ? JSON.parse(read('reader.json')) : null, analyzed: rows('analyzed.txt'),
    ...s.diagnose && {diagnosis: {samples: rows('diagnosis.txt'), records: rows('plans.txt')}}})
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
const d = result.delivery;
if (d) {
  console.log('\nRequired alerts, seconds at p50 / p95 / p99 until the receiver confirmed them. Scored time only.');
  console.log('customer  receiver    required  from first attempt       from schedule            recorded to confirmed');
  for (const [customer, c] of Object.entries(d.customers)) {
    const m = c.steady;
    if (m) console.log(customer.padEnd(9), c.receiver.padEnd(11), String(m.required).padStart(8), '', three(m.delivered.fromFirstAttempt),
      three(m.delivered.fromSchedule), three(m.recordedToConfirmed));
  }
  console.log('Alerts of the whole run. Only the healthy receivers are judged.');
  for (const group of ['healthy', 'faulty', 'unapproved']) if (d[group].alerts) console.log(' ', group.padEnd(11), JSON.stringify(d[group]));
  for (const [customer, c] of Object.entries(d.customers)) {
    if (c.receiver !== 'healthy' || c.alerts !== c.delivered || c.deliveredAgain) {
      const {warmup, steady, burst, receiver, ...counts} = c;
      console.log(' ', customer, receiver, JSON.stringify(counts));
    }
  }
  console.log('Receiver times against recorded delivery times', JSON.stringify(d.check));
  console.log(`Clock offsets of receivers and database ${d.receiverClocks.before.offsetMs.toFixed(1)} and ${d.receiverClocks.after.offsetMs.toFixed(1)} ms.\n`);
}
const stages = [['unaccepted', 'to be accepted'], ['unstored', 'to be stored'], ['unpublished', 'to be published']];
if (d) stages.push(['undelivered', 'to be delivered']);
for (const [stage, text] of stages) {
  const most = result.queues.reduce((a, q) => q[stage].count > a[stage].count ? q : a, result.queues[0]);
  const oldest = result.queues.reduce((a, q) => q[stage].oldestMs > a[stage].oldestMs ? q : a, result.queues[0]);
  if (most) console.log(`Most ${stage === 'undelivered' ? 'alerts' : 'events'} waiting ${text}: ${most[stage].count} after ${seconds(most.atMs)} s. ` +
    `Longest wait: ${seconds(oldest[stage].oldestMs)} s, ${oldest[stage].worst?.customer ?? 'nobody'} after ${seconds(oldest.atMs)} s.`);
}
const {copies, reader, publication: q} = result;
copies.intake.forEach((c, i) => console.log(`Intake copy ${i + 1}: ${c.firstSentPercent}% of the scored events first, ` +
  `${c.answered} of ${c.tried} attempts answered, ${c.refused} refused, ${c.acceptedEvents} events accepted, ${c.acceptedPercent}%.`));
copies.gateway.forEach((c, i) => console.log(`Gateway copy ${i + 1}: ${c.answered} useful answers to the live reader and the look-ups, ${c.percent}%.`));
console.log(reader ? `Live reader from ${seconds(reader.fromMs)} to ${seconds(reader.toMs)} s, ${reader.requests} requests.` : 'No live reader.');
if (q) {
  console.log('\nPublication queue');
  for (const [name, part] of [['With a backlog', q.split.backlog], ['Without a backlog', q.split.noBacklog]]) {
    if (!part) { console.log(`${name}: never.`); continue; }
    console.log(`${name}: ${part.seconds} s, ${part.settledBatches} batches published.`);
    for (const [statement, stage] of Object.entries(part.stages)) console.log('  ', statement.padEnd(8), JSON.stringify(stage));
    if (part.rest) console.log('   Rest of the time of the workers', JSON.stringify(part.rest));
    for (const session of part.sessions.slice(0, 8)) console.log('   sessions', JSON.stringify(session));
  }
  console.log('Largest backlog', JSON.stringify(q.largest));
  console.log(`Most connections to the database: ${q.mostConnections}.`);
  for (const m of q.maintenance) console.log(`Automatic ${m.kind} of ${m.table} after ${seconds(m.atMs)} s, took ${m.elapsedMs} ms.`);
  for (const {example, ...p} of q.plans) console.log('Plan', JSON.stringify(p));
  console.log('');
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
for (const reason of d?.breaches ?? []) console.log('Check failed.', reason);
if (d?.faulty.required > d?.faulty.delivered) {
  console.log(`Not judged. ${d.faulty.required - d.faulty.delivered} of ${d.faulty.required} required alerts of ` +
    'deliberately faulty receivers were not delivered.');
}
for (const note of result.notes) console.log('Note.', note);
for (const reason of result.missed) console.log('Limit missed.', reason);
for (const reason of result.unfit) console.log('Unfit to score.', reason);
console.log({
  pass: d?.faulty.alerts ? 'All limits were met for the customers with a healthy receiver.' : 'All limits were met.',
  missed: 'The limits were missed.', unfit: 'This run cannot be scored.',
  breach: 'An alert reached the wrong place, or its record is wrong.'
}[result.verdict]);
process.exitCode = exitCode(result.verdict);
