// Scores a collector run inside the loader and prints a summary. The full
// result stays in /tmp/result.json until the runner copies it. Tests give another folder.
import {availableParallelism} from 'node:os';
import {readFileSync, writeFileSync} from 'node:fs';
import {settings} from './collector-plan.mjs';
import {exitCode, score} from './collector-score.mjs';

const file = name => `${process.argv[4] ?? '/tmp'}/${name}`;
const read = name => readFileSync(file(name), 'utf8');
const lines = name => read(name).split('\n').filter(Boolean);
const s = settings(process.env);
const final = JSON.parse(read('final.json'));
const load = JSON.parse(read('load.json'));
const journal = JSON.parse(read('journal.json'));
const complete = JSON.parse(read('complete.json'));
const result = {
  tool: 'collector', revision: process.env.REVISION, takenAt: new Date(load.startedAt).toISOString(), settings: s,
  ...score({settings: s, project: process.env.PROJECT, load, issued: Number(process.argv[2]),
    rows: lines('rows.txt').map(line => line.split('\t')).map(([time, marker, who]) => [Number(time), marker === '-' ? '' : marker, who]),
    requests: journal.requests, sentUnexpected: journal.violations, samples: lines('samples.jsonl').map(JSON.parse),
    stored: lines('stages.txt').map(JSON.parse), reports: lines('reports.jsonl').map(JSON.parse),
    stop: s.stopSeconds ? JSON.parse(read('stop.json')) : null, quarantined: final.quarantined, finalPosition: final.position,
    drained: process.argv[3] === '1', finalReport: complete?.status ?? null, refusedReport: JSON.parse(read('refused.json')),
    stats: read('stats.txt'), cpus: availableParallelism()})
};
writeFileSync(file('result.json'), JSON.stringify(result, null, 1));

const seconds = ms => ms === null ? 'never' : (ms / 1000).toFixed(1);
const three = w => [w.p50, w.p95, w.p99].map(seconds).join(' / ').padEnd(23);
console.log(`\nOne collector, ${s.rate} rows per second offered, a pause of ${s.pollMs / 1000} s and ${s.pageRows} rows per page.`);
console.log('Seconds at p50 / p95 / p99 of rows, from the source row and in the last column from acceptance.');
console.log('phase      rows  logged/s  accepted/s  accepted                searchable              stored after acceptance');
for (const [name, x] of Object.entries(result.phases)) {
  console.log(name.padEnd(8), String(x.rows).padStart(6), String(x.generatedPerSecond).padStart(9),
    String(x.acceptedPerSecond).padStart(11), '', three(x.accepted), three(x.searchable), three(x.storedAfterAccepted));
}
console.log(`\nCycles of the collector. The log had ${result.logRows} rows in the end, ` +
  `${result.otherRows.collector} of them from the collector and ${result.otherRows.others} from other sessions.`);
console.log('start s  busy s  pages  rows   caught up  log position');
for (const c of result.cycles.filter(c => c.rows || c.fromMs >= 0)) {
  console.log(seconds(c.fromMs).padStart(7), seconds(c.busyMs).padStart(7), String(c.pages).padStart(6), String(c.rows).padStart(6),
    (c.caughtUp ? 'yes' : 'no').padStart(9), String(c.position ?? '-').padStart(13));
}
const {most, catchUp} = result;
console.log(`\nMost rows waiting at the source ${most.waitingRows}, the oldest for ${seconds(most.oldestMs)} s. ` +
  `Oldest checkpoint ${seconds(most.checkpointAgeMs)} s. Most accepted and not stored ${most.acceptedNotStored}.`);
for (const q of result.series.filter((q, i) => i % 5 === 0)) {
  console.log(`  after ${seconds(q.atMs).padStart(6)} s  waiting ${String(q.waiting.count).padStart(7)}  oldest ${seconds(q.waiting.oldestMs).padStart(6)} s` +
    `  checkpoint age ${seconds(q.checkpointAgeMs).padStart(6)} s`);
}
if (result.stop) {
  const {askedMs, stoppedMs, resumedMs} = result.stop;
  console.log(`Stop asked for after ${seconds(askedMs)} s, done after ${seconds(stoppedMs)} s. Restart after ${seconds(resumedMs)} s.`);
}
if (catchUp) {
  console.log(`After the restart ${catchUp.rows} rows in ${catchUp.cycles} cycles and ${seconds(catchUp.ms)} s until it had caught up, ` +
    `${catchUp.rowsPerBusySecond} rows per second while it worked.`);
}
console.log(`Limit that the settings imply: ${result.impliedRowsPerSecond} rows per second. Measured: ` +
  (result.capacityRowsPerSecond === null ? 'no cycle reached its limit of pages.' : `${result.capacityRowsPerSecond} rows per second in cycles that ended with rows left.`));
for (const [when, c] of Object.entries(result.reconciled)) console.log(`Account, ${when === 'end' ? 'at the end' : 'while stopped'}:`, JSON.stringify(c));
console.log('Checks', JSON.stringify(result.checks), 'repeated deliveries', result.repeated);
const {services, ...machine} = result.hardware;
console.log('Machine', JSON.stringify(machine));
for (const [name, u] of Object.entries(services)) {
  console.log(`  ${name.padEnd(20)} CPU mean ${u.cpuPercentMean}%, max ${u.cpuPercentMax}%, memory max ${u.memoryMiBMax} MiB`);
}
for (const reason of result.violations) console.log('Check failed.', reason);
for (const reason of result.unfit) console.log('Unfit to score.', reason);
for (const reason of result.missed) console.log('Missed.', reason);
console.log({pass: 'The collector kept up, its rows were searchable in time, and every row is accounted for.', failed: 'A check failed.',
  missed: 'A limit was missed. ' + (result.unfinished || result.unpublished ? 'Not every row arrived.' : 'Every row is accounted for.'), unfit: 'This run cannot be scored.'}[result.verdict]);
process.exitCode = exitCode(result.verdict);
