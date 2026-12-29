// Read one or more completed local run logs from stdin. Keep numerical
// aggregates only. Never copy fixture credentials or event bodies into docs.
import assert from 'node:assert/strict';
import {createInterface} from 'node:readline';

const runs = [];
let run;
let drained, offsets, pairs, mixed, canonical;
for await (const line of createInterface({input:process.stdin,crlfDelay:Infinity})) {
  const start = /^Starting auditflow-stress-\d+-\d+-\d+ for (\d+) customers, (\d+) unique events plus (\d+) replays and (\d+) alerts\.$/.exec(line);
  if (start) {
    assert.ok(!run,'Unverified run before next start');
    const [customers,events,replays,alerts] = start.slice(1).map(Number);
    assert.ok(customers >= 16 && customers <= 100 && replays === customers*500);
    assert.ok(events > 0 && events <= 52000000 && alerts > 0 && alerts <= events);
    run = {customers,events,alerts,partitions:0,peakLag:0,storageMs:0,samples:[]};
    drained = offsets = pairs = mixed = canonical = false;
  }
  if (!run) continue;
  const {customers,events,alerts,samples} = run;
  const row = /^Progress (\d+)s accepted=(\d+) stored=(\d+) gap=(\d+) peak=(\d+)$/.exec(line);
  if (row) {
    const [t,accepted,stored,gap] = row.slice(1).map(Number);
    const previous = samples.at(-1) ?? [0,0,0];
    assert.ok(!drained && t > previous[0] && t < 86400);
    assert.ok(accepted >= previous[1] && accepted <= events);
    assert.ok(stored >= previous[2] && stored <= events);
    assert.equal(gap, Math.max(0,accepted-stored));
    samples.push([t,accepted,stored]);
  }
  if (line.startsWith('Acknowledged ')) {
    assert.ok(!canonical && !drained &&
      line === 'Acknowledged ' + events + ' canonical events, 0 pending publication batches.',
      'Inconsistent publication receipts');
    canonical = true;
  }
  const end = /^Stored (\d+) events, recorded (\d+) alerts after (\d+)s$/.exec(line);
  if (end && Number(end[1]) === events && Number(end[2]) === alerts) {
    const t = Number(end[3]);
    assert.ok(samples.length && t >= samples.at(-1)[0] && t < 86400);
    if (samples.at(-1)[0] === t) samples.pop();
    samples.push([t,events,events]);
    drained = true;
  }
  const peak = /Enrichment backlog total=\d+ largest=\d+ peakTotal=(\d+)/.exec(line);
  if (peak) run.peakLag = Math.max(run.peakLag,Number(peak[1]));
  const span = /^Storage span (\d+(?:\.\d{1,3})?)s$/.exec(line);
  if (span) run.storageMs = Math.round(1000*Number(span[1]));
  if (/^Intake partition \d+ offset \d+$/.test(line)) run.partitions++;
  const kafka = /^(\d+) received, (\d+) enriched, (\d+) dead-letter partitions, 0 failed records$/.exec(line);
  // Historical captures predate durable publication. Both topics counted
  // the 500 retries per customer. New runs acknowledge canonical events only.
  if (kafka) offsets = drained && Number(kafka[1]) === events + customers*500
    && Number(kafka[2]) === (canonical ? events : Number(kafka[1]))
    && Number(kafka[3]) === run.partitions + 6;
  const n = customers * (customers - 1);
  if (line === n + ' mixed-customer batches refused') mixed = true;
  if (line === 'Checked ' + n + ' directed customer pairs.') pairs = true;
  if (line === 'Verified ' + events + ' events and ' + alerts + ' alerts. No cross-customer markers detected.') {
    assert.ok(drained && mixed && pairs && offsets && samples.length > 2,'Missing stress checks');
    assert.ok(run.peakLag > 0 && run.storageMs > 0 && run.partitions > 0,'Missing run measurements');
    runs.push(run);
    run = undefined;
  }
}
assert.ok(!run && runs.length > 0,'Supply complete verified runs only');
process.stdout.write(JSON.stringify(runs) + '\n');
