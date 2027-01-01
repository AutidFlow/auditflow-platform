// Scores a measured run inside the loader and prints a summary. The full
// result stays in /tmp/result.json until the runner copies it. Tests give another folder.
import {existsSync, readFileSync, writeFileSync} from 'node:fs';
import {KINDS} from './auditing.mjs';
import {describe} from './compare.mjs';
import {reliable} from './delivery.mjs';
import {lossName} from './losses.mjs';
import {settings} from './schedule.mjs';
import {exitCode, score} from './score.mjs';

const file = name => `${process.argv[2] ?? '/tmp'}/${name}`;
const read = name => readFileSync(file(name), 'utf8');
const rows = name => read(name).split('\n').filter(line => /^[[{]/.test(line)).map(line => JSON.parse(line));
const s = settings(process.env);
const run = JSON.parse(read('run.json'));
const stored = [];
const aside = [];
for (const [kind, ...row] of rows('stages.txt')) (kind === 'stored' ? stored : aside).push(row);
// A damaged line counts as a broken sample and does not stop the scoring.
const sample = line => { try { return JSON.parse(line); } catch { return null; } };
const deliveries = s.delivery && {
  alerts: rows('alerts.txt'), receipts: rows('receipts.txt'),
  clockSamples: read('receiver-clock.txt').split('\n').filter(Boolean).map(sample)
};
const optional = name => existsSync(file(name)) && read(name).trim() ? JSON.parse(read(name)) : null;
const result = {
  revision: process.env.REVISION, takenAt: new Date(run.startedAtMs).toISOString(), settings: s,
  ...score({settings: s, run, stored, aside, samples: rows('queues.txt'), stats: read('stats.txt'), project: process.env.PROJECT,
    clocks: {before: JSON.parse(read('clock-before.json')), after: JSON.parse(read('clock-after.json'))},
    machine: run.machine, lookups: run.lookups, losses: rows('losses.txt'), ...deliveries,
    // Each of them leaves its file only when all its checks passed.
    held: optional('held.json'), reader: optional('reader.json'), auditors: optional('auditors.json'), analyzed: rows('analyzed.txt'),
    ...s.diagnose && {diagnosis: {samples: rows('diagnosis.txt'), records: rows('plans.txt')}}})
};
writeFileSync(file('result.json'), JSON.stringify(result, null, 1));

const seconds = ms => ms === null ? 'never' : (ms / 1000).toFixed(2);
const three = w => [w.p50, w.p95, w.p99].map(seconds).join(' / ').padEnd(24);
const TITLES = {
  firstMinute: result.firstMinuteScored ? 'First minute on an empty database, partly scored' : 'First minute on an empty database, not scored',
  warmup: 'Whole warm-up, not scored', steady: 'Steady load, scored',
  // A qualification judges both, with limits of their own.
  burst: s.rules.qualification ? 'Burst, scored' : 'Burst, not scored',
  afterBurst: 'Steady load after the burst, ' + (s.rules.qualification ? 'scored' : 'not scored')
};
console.log(`\nRules of this run: ${describe(result.rules)}.`);
// With the default the warm-up is the first minute.
const PHASES = Object.keys(TITLES).filter(p => result.all[p] && !(p === 'warmup' && s.warmupSeconds === 60));
for (const phase of PHASES) {
  console.log(`\n${TITLES[phase]}. Seconds at p50 / p95 / p99 of events.`);
  console.log('customer    events  accepted, first attempt  accepted, schedule       searchable, first attempt  searchable, schedule      p95 at the latest');
  const lines = phase === 'steady' ? Object.entries(result.customers)
    : ['worst', 'smallest', 'largest'].map(role => [result[role], result.customers[result[role]]]);
  for (const [customer, c] of [...new Map(lines), ['all', result.all]]) {
    const m = c[phase];
    if (m) console.log(customer.padEnd(9), String(m.events).padStart(8), '', three(m.accepted.fromFirstAttempt),
      three(m.accepted.fromSchedule), three(m.searchable.fromFirstAttempt).padEnd(26), three(m.searchable.fromSchedule), '', seconds(m.searchable.atMost.p95));
  }
}
if (result.firstMinuteScored) console.log('\nThe scored time includes part of the first minute on an empty database.');
console.log('\nWhen scoring began');
const late = Object.entries(result.customers).filter(([, c]) => c.atStart.backlog);
if (!late.length) console.log('  no customer had a backlog or was behind schedule.');
for (const [customer, {atStart: {backlog, behindScheduleMs, clearedAfterMs, ...waiting}}] of late) {
  const queues = Object.entries(waiting).filter(([, w]) => w.count).map(([queue, w]) => `${queue} ${w.count}, oldest ${seconds(w.oldestMs)} s`);
  console.log(`  ${customer} was ${seconds(behindScheduleMs)} s behind schedule. ${queues.join('. ')}. ` +
    (clearedAfterMs === null ? 'This was never cleared.' : `Cleared ${seconds(clearedAfterMs)} s later.`));
}
console.log(`\nWorst customer ${result.worst}, smallest ${result.smallest}, largest ${result.largest}.`);
console.log('Unfinished events', JSON.stringify(result.unfinished));
for (const [customer, c] of Object.entries(result.customers)) {
  if (Object.values(c.unfinished).some(Boolean)) console.log(' ', customer, JSON.stringify(c.unfinished));
}
const refused = {};
for (const c of Object.values(result.customers)) for (const [k, n] of Object.entries(c.refusals)) refused[k] = (refused[k] ?? 0) + n;
console.log('Refused attempts', JSON.stringify(refused));
const [refusedMost, {longestRefusals}] = Object.entries(result.customers).reduce((a, b) => b[1].longestRefusals > a[1].longestRefusals ? b : a);
if (longestRefusals) console.log(`Longest run of refusals: ${longestRefusals} for one batch of ${refusedMost}`);
const {repeated, unexplained} = result.unanswered;
if (repeated.length || unexplained) {
  console.log(`Attempts without an answer: ${repeated.reduce((n, [, , , times]) => n + times, 0)} at a copy that was lost, ${unexplained} others.`);
}
const again = Object.entries(result.retries.customers).flatMap(([customer, own]) => Object.entries(own).map(([part, r]) => ({customer, part, ...r})));
if (again.length) {
  const most = again.reduce((a, b) => b.repeatedPercent > a.repeatedPercent ? b : a), slowest = again.reduce((a, b) => b.slowestMs > a.slowestMs ? b : a);
  console.log(`More attempts after ${seconds(result.retries.fromMs)} s, apart from losses: at most ${most.repeatedPercent}%, ${most.customer} in ${most.part}. ` +
    `Slowest acceptance ${seconds(slowest.slowestMs)} s, ${slowest.customer} in ${slowest.part}.`);
}
for (const l of result.losses) {
  const when = ms => ms === null ? 'never' : `after ${seconds(ms)} s`;
  console.log(`Lost ${lossName(l)} ${when(l.fromMs)}, started again ${when(l.startedMs)}, healthy ${when(l.healthyMs)}.` +
    (['intake', 'gateway'].includes(l.service) ? ` The loader stopped sending to it ${when(l.outMs)} and began again ${when(l.backMs)}.` : ''));
}
if (result.judged.length > 1) {
  console.log('Judged parts of the run, with the slowest customer for each 95%.');
  for (const {name, worst} of result.judged) {
    console.log(`  ${name ? name.slice(2) : s.rules.loss === 'relaxed' && result.losses.length ? 'steady load apart from losses' : 'steady load'}: ` +
      Object.entries(worst).map(([figure, {customer, p95}]) => `${{firstSent: 'first sent', delivered: 'alerts'}[figure] ?? figure} ${seconds(p95)} s (${customer})`).join(', '));
  }
}
const d = result.delivery;
if (d) {
  for (const phase of PHASES) {
    console.log(`\nRequired alerts, seconds at p50 / p95 / p99 until the receiver confirmed them. ${TITLES[phase]}.`);
    console.log('customer  receiver    required  from first attempt       from schedule            recorded to confirmed');
    const shown = phase === 'steady' ? Object.keys(d.customers) : [...new Set([result.worst, result.smallest, result.largest])];
    for (const customer of shown) {
      const c = d.customers[customer], m = c?.[phase];
      if (m) console.log(customer.padEnd(9), c.receiver.padEnd(11), String(m.required).padStart(8), '', three(m.delivered.fromFirstAttempt),
        three(m.delivered.fromSchedule), three(m.recordedToConfirmed));
    }
  }
  console.log('Alerts of the whole run. Only the healthy receivers are judged.');
  for (const group of ['healthy', 'faulty', 'unapproved']) if (d[group].alerts) console.log(' ', group.padEnd(11), JSON.stringify(d[group]));
  for (const [customer, c] of Object.entries(d.customers)) {
    if (c.receiver !== 'healthy' || c.alerts !== c.delivered || c.deliveredAgain) {
      const {firstMinute, warmup, steady, burst, afterBurst, receiver, ...counts} = c;
      console.log(' ', customer, receiver, JSON.stringify(counts));
    }
  }
  console.log('Receiver times against recorded delivery times', JSON.stringify(d.check));
  const {changes, ...clock} = d.clock;
  console.log('Clocks of receivers and database', JSON.stringify(clock));
  console.log(changes.length ? `Their distance changed ${changes.length} times: ` + changes.map(c => `${c.byMs} ms after ${seconds(c.atMs)} s`).join(', ') + '.'
    : 'No change of their distance was larger than the uncertainty of the samples.');
  console.log('');
}
const stages = [['unaccepted', 'to be accepted'], ['unstored', 'to be stored'], ['unpublished', 'to be published']];
if (d) stages.push(['undelivered', 'to be delivered']);
for (const [stage, text] of stages) {
  const most = result.queues.reduce((a, q) => q[stage].count > a[stage].count ? q : a, result.queues[0]);
  const oldest = result.queues.reduce((a, q) => q[stage].oldestMs > a[stage].oldestMs ? q : a, result.queues[0]);
  if (most) console.log(`Most ${stage === 'undelivered' ? 'alerts' : 'events'} waiting ${text}: ${most[stage].count} after ${seconds(most.atMs)} s. ` +
    `Longest wait: ${seconds(oldest[stage].oldestMs)} s, ${oldest[stage].worst?.customer ?? 'nobody'} after ${seconds(oldest.atMs)} s.`);
}
console.log(result.drain.after === 'burst' ? `Queues after the burst, which ended after ${seconds(result.drain.fromMs)} s` : 'Queues after the end of the load');
for (const [queue, w] of Object.entries(result.drain.queues)) {
  console.log(`  ${queue.padEnd(12)} most ${w.most}, oldest ${w.oldestMs === null ? 'unknown' : seconds(w.oldestMs) + ' s'}, ` +
    (w.afterMs === null ? 'did not drain' : `drained after ${seconds(w.afterMs)} s`) + (w.customer ? `, last ${w.customer}.` : '.'));
}
if (d && Object.values(d.customers).some(c => !reliable(c.receiver))) {
  console.log('  undelivered leaves out customers with a slow, refusing, failing or hanging receiver.');
}
const {copies, reader, auditors, publication: q, claiming: a} = result;
copies.intake.forEach((c, i) => console.log(`Intake copy ${i + 1}: ${c.firstSentPercent}% of the scored events first, ` +
  `${c.answered} of ${c.tried} attempts answered, ${c.refused} refused, ${c.acceptedEvents} events accepted, ${c.acceptedPercent}%.`));
copies.gateway.forEach((c, i) => console.log(`Gateway copy ${i + 1}: ${c.answered} useful answers to the live reader and the look-ups, ${c.percent}%.`));
console.log(reader ? `Live reader from ${seconds(reader.fromMs)} to ${seconds(reader.toMs)} s, ${reader.requests} requests.` : 'No live reader.');
if (auditors) {
  console.log('Auditors during the load. Only the time of ordinary lists has a limit.');
  console.log('                          answered  refused  refused again  95% in s');
  for (const [kind, name] of Object.entries(KINDS)) {
    console.log(`  ${name.padEnd(23)}`, String(auditors.answered?.[kind]).padStart(8), String(auditors.refused?.[kind]).padStart(8),
      String(auditors.stillRefused?.[kind]).padStart(14), (Number.isFinite(auditors.p95Ms?.[kind]) ? seconds(auditors.p95Ms[kind]) : 'none').padStart(9));
  }
  const {longestExport: longest, cutAtEnd, broken, endedByClient} = auditors;
  if (longest?.events) console.log(`  The report that took longest had ${longest.events} events, ${longest.megabytes} MB, and was complete after ${seconds(longest.ms)} s.`);
  if (cutAtEnd) console.log(`  ${cutAtEnd} reports were still under way after the auditors stopped and were given up.`);
  for (const [what, kinds] of [['broke', broken], ['were ended by their client, which waited in vain', endedByClient]]) {
    if (Object.keys(kinds ?? {}).length) console.log(`  Requests that ${what}: ${Object.entries(kinds).map(([kind, n]) => `${n} of ${KINDS[kind]}`).join(', ')}.`);
  }
}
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
if (a) {
  console.log('Alerts that wait for delivery');
  for (const [name, part] of [['With an alert due for more than 2 s', a.split.waiting], ['Without one', a.split.notWaiting]]) {
    if (!part) { console.log(`${name}: never.`); continue; }
    console.log(`${name}: ${part.seconds} s.`);
    for (const [statement, cost] of Object.entries(part.statements)) console.log('  ', statement.padEnd(13), JSON.stringify(cost));
    for (const session of part.sessions.slice(0, 5)) console.log('   sessions', JSON.stringify(session));
  }
  console.log('Most alerts due', JSON.stringify(a.largest));
  for (const m of a.refreshes) console.log(`Automatic ${m.kind} of ${m.table} after ${seconds(m.atMs)} s, took ${m.elapsedMs} ms.`);
  for (const {example, steps, ...p} of a.plans) {
    console.log('Plan', JSON.stringify(p));
    for (const [step, cost] of Object.entries(steps)) console.log('  ', step.padEnd(10), JSON.stringify(cost));
  }
  console.log('');
}
console.log(result.emptyAfterMs === null ? 'The queues did not become empty.'
  : `All queues were empty ${seconds(result.emptyAfterMs)} s after the last scheduled event.`);
console.log(`Clock offsets ${result.clocks.before.offsetMs.toFixed(1)} and ${result.clocks.after.offsetMs.toFixed(1)} ms. ` +
  `Look-ups ${JSON.stringify(result.lookups)}.`);
const {services, samples, disk, ...machine} = result.hardware;
console.log('Machine', JSON.stringify({...machine, samples}));
console.log(disk.unavailable ? `Disk use is unknown, because ${disk.unavailable}.` : 'Disk ' + JSON.stringify(disk));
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
const verdicts = {
  pass: d?.faulty.alerts ? 'All limits were met for the customers with a healthy receiver.' : 'All limits were met.',
  missed: 'The limits were missed.', unfit: 'This run cannot be scored.',
  breach: 'An alert reached the wrong place, or its record is wrong.'
};
console.log(verdicts[result.verdict]);
if (result.lossRules) {
  console.log(`\nThe same measurements with either rule for a lost copy. The exit code follows LOSS_RULE=${s.rules.loss}. The checks below hold for both.`);
  for (const [loss, {verdict, missed, unfit}] of Object.entries(result.lossRules)) {
    console.log(`  ${loss}: ${verdicts[verdict]}`);
    for (const reason of verdict === 'unfit' ? unfit : missed) console.log('    ' + reason);
  }
}
process.exitCode = exitCode(result.verdict);
