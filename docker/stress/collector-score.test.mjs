import assert from 'node:assert/strict';
import test from 'node:test';
import {exitCode, score} from './collector-score.mjs';
import {plan, settings} from './collector-plan.mjs';

const START = 1_700_000_000_000;
const ENV = {RATE: '10', WARMUP_SECONDS: '10', MEASURE_SECONDS: '30', STOP_SECONDS: '10', CATCH_UP_SECONDS: '20',
  COLLECTOR_POLL_MS: '10000', COLLECTOR_BATCH_SIZE: '10', REFUSED_ROWS: '0'};

// A collector of its own: ten seconds after each cycle it reads up to 20 pages of ten rows,
// 100 ms each. One row of the log in front, and one of a stranger after every hundred.
function fixture(change = () => {}, env = {}, {speed = 200, until = Infinity} = {}) {
  const s = settings({...ENV, ...env});
  const p = plan(s);
  const rows = [[START * 1000 - 5_000_000, '', 'other']];
  for (let n = 0; n < p.rows; n++) {
    rows.push([(START + p.due(n)) * 1000 + 500, 'r_' + n, 'other']);
    if (n % 100 === 99) rows.push([(START + p.due(n)) * 1000 + 600, '', 'agent']);
  }
  const stop = {stoppedAt: START + p.of('stopped').from, resumedAt: START + p.of('stopped').to};
  const requests = [], stored = [], samples = [];
  let position = 1, since = START - 1000;
  const sample = at => samples.push({at, monotonic: at, position, since, busy: 50, stolen: 0});
  const rest = (from, to) => { for (let at = from; at < to; at += 1000) sample(at); };
  for (let t = START; t < START + p.endMs + 60000 && t < START + until;) {
    if (s.stopSeconds && t >= stop.stoppedAt && t < stop.resumedAt) { rest(t, stop.resumedAt); t = stop.resumedAt; }
    let at = t, left = speed;
    for (let page = 0; page < 20 && left > 0; page++) {
      requests.push({kind: 'verify', arrived: at, answered: at + 1, status: 204});
      const read = [];
      let end = position;
      while (end < rows.length && rows[end][0] / 1000 < at && read.length < Math.min(10, left)) {
        if (rows[end][1]) read.push(rows[end][1]);
        end++;
      }
      left -= read.length;
      if (read.length) requests.push({kind: 'batch', arrived: at + 40, answered: at + 60, status: 200, accepted: read, refused: [], other: 0});
      for (const marker of read) {
        const time = rows.find(r => r[1] === marker)[0];
        stored.push(['id-' + marker, marker, time, at + 200, at + 300]);
      }
      const behind = end < rows.length && rows[end][0] / 1000 < at;
      if (!behind) {
        requests.push({kind: 'claim', arrived: at + 70, answered: at + 80, status: 200, to: at, through: at, reason: null});
        since = at;
      }
      requests.push({kind: 'verify', arrived: at + 82, answered: at + 84, status: 204});
      position = end;
      at += 100;
      sample(at);
      if (!behind) break;
    }
    rest(at + 100, at + s.pollMs);
    t = at + s.pollMs;
  }
  // One look through the gateway after twelve seconds.
  const asked = START + 12000;
  const input = {
    settings: s, project: 'p', rows, requests, stored, samples, stop: s.stopSeconds ? stop : null, quarantined: [], issued: 0,
    load: {startedAt: START, rows: p.rows}, finalPosition: position,
    reports: [{asked, answered: asked + 100, status: 'UNVERIFIED',
      confirmedThrough: requests.filter(q => q.kind === 'claim' && q.answered < asked).at(-1).through,
      newest: stored.filter(e => e[3] < asked).at(-1)?.[0]}],
    drained: true, sentUnexpected: 0, finalReport: 'COMPLETE', refusedReport: null, cpus: 8,
    stats: Array.from({length: 20}, (_, i) => `${START / 1000 + i * 5}\tp-collector-agent-1\t50.0%\t100MiB / 256MiB\n`).join('')
  };
  change(input);
  return score(input);
}

test('a collector that keeps up passes, and its restart and catch-up are reported', () => {
  const r = fixture();
  assert.deepEqual([r.violations, r.unfit, r.missed], [[], [], []]);
  assert.equal(r.verdict, 'pass');
  assert.deepEqual(r.reconciled.end, {generated: 900, accepted: 900, refused: 0, inDelivery: 0, waiting: 0, lost: 0});
  const {stopped} = r.reconciled;
  assert.equal(stopped.generated, 700);
  assert.equal(stopped.accepted + stopped.waiting, 700);
  assert.ok(stopped.waiting >= 100, String(stopped.waiting));
  assert.equal(r.phases.steady.rows, 300);
  // Rows arrive evenly between two readings that are ten seconds apart.
  assert.ok(Math.abs(r.phases.steady.accepted.p50 - 5500) < 600, String(r.phases.steady.accepted.p50));
  assert.ok(r.phases.steady.searchable.p95 > r.phases.steady.accepted.p95);
  assert.ok(r.catchUp.ms < 5000 && r.catchUp.rows >= stopped.waiting);
  assert.equal(r.capacityRowsPerSecond, null);
});

test('a collector that is too slow has fallen behind although it finishes later', () => {
  const r = fixture(() => {}, {RATE: '30'});
  assert.equal(r.verdict, 'missed');
  assert.match(r.missed.join(), /behind/);
  // 200 rows in two seconds, and then the pause.
  assert.ok(Math.abs(r.capacityRowsPerSecond - 200 / 12) < 0.5, String(r.capacityRowsPerSecond));
  assert.ok(Math.abs(r.impliedRowsPerSecond - 20) < 0.01);
});

test('waiting rows at the end are counted by the checkpoint and are misses', () => {
  const r = fixture(() => {}, {STOP_SECONDS: '0', RATE: '30'}, {until: 40000});
  const {generated, accepted, waiting, lost} = r.reconciled.end;
  assert.equal(generated, 1200);
  assert.equal(accepted + waiting, generated);
  assert.ok(waiting > 0);
  assert.equal(lost, 0);
  assert.equal(r.unfinished, waiting);
  assert.equal(r.phases.steady.accepted.p99, null);
  assert.deepEqual(r.violations, []);
  assert.equal(r.verdict, 'missed');
});

test('a row that the checkpoint passed without a receipt is lost', () => {
  const r = fixture(({requests, stored}) => {
    const batch = requests.find(q => q.kind === 'batch' && q.accepted.includes('r_150'));
    batch.accepted = batch.accepted.filter(m => m !== 'r_150');
    stored.splice(stored.findIndex(e => e[1] === 'r_150'), 1);
  });
  assert.equal(r.reconciled.end.lost, 1);
  assert.equal(r.verdict, 'failed');
});

test('an accepted page that is not in the checkpoint yet is not waiting, lost or counted twice', () => {
  const r = fixture(input => { input.finalPosition -= 8; });
  assert.deepEqual([r.reconciled.end.inDelivery, r.reconciled.end.lost, r.reconciled.end.waiting], [7, 0, 0]);
  assert.equal(r.verdict, 'pass');
});

test('rows from before the enrollment count for the position and for nothing else', () => {
  const r = fixture(input => {
    input.finalPosition += 5000;
    for (const x of input.samples) x.position += 5000;
  }, {HISTORY_ROWS: '5000'});
  assert.equal(r.verdict, 'pass');
  assert.equal(r.reconciled.end.generated, 900);
  assert.equal(r.logRows, 5910);
});

test('a page that is delivered again counts once', () => {
  const r = fixture(({requests}) => {
    const batch = requests.find(q => q.kind === 'batch');
    requests.push({...batch, arrived: batch.arrived + 30, answered: batch.answered + 30});
  });
  assert.equal(r.reconciled.end.accepted, 900);
  assert.equal(r.repeated, 10);
  assert.equal(r.verdict, 'pass');
});

test('the log has to hold exactly the statements that were sent', () => {
  assert.match(fixture(({rows}) => { rows.push([START * 1000, 'r_5', 'other']); }).violations.join(), /generated/);
  assert.match(fixture(({load}) => { load.rows++; }).violations.join(), /generated/);
});

test('an accepted row that was not stored is a miss, and one that is stored twice is a defect', () => {
  assert.equal(fixture(({stored}) => { stored.pop(); }).verdict, 'missed');
  assert.match(fixture(({stored}) => { stored.push([...stored[0]]); }).violations.join(), /twice/);
  assert.match(fixture(({stored}) => { stored[3][2] += 1; }).violations.join(), /another time/);
});

test('a stop that came too late makes a run unfit', () => {
  const late = ms => fixture(({stop}) => { stop.stoppedAt += ms; }, {STOP_SECONDS: '30'});
  assert.equal(late(5000).verdict, 'pass');
  assert.match(late(12000).unfit.join(), /stopped 12 s/);
  assert.equal(late(12000).stop.stoppedMs, plan(settings({...ENV, STOP_SECONDS: '30'})).of('stopped').from + 12000);
  assert.match(fixture(({stop}) => { stop.resumedAt += 12000; }).unfit.join(), /started again 12 s/);
});

test('one unexpected request or answer fails a run in which everything else is right', () => {
  const r = fixture(input => { input.sentUnexpected = 1; });
  assert.match(r.violations.join(), /unexpected/);
  assert.equal(exitCode(r.verdict), 1);
});

test('rows that wait too long between acceptance and storage are a miss although the collector kept up', () => {
  const later = ms => ({stored}) => { for (const e of stored) { e[3] += ms; e[4] += ms; } };
  const noReports = change => input => { change(input); input.reports[0].confirmedThrough = START - 1; input.reports[0].newest = null; };
  const slow = fixture(noReports(later(100000)));
  assert.ok(slow.keptUp);
  assert.ok(slow.phases.steady.storedAfterAccepted.p95 >= 100000);
  assert.match(slow.missed.join(), /searchable/);
  assert.deepEqual(slow.violations, []);
  assert.doesNotMatch(fixture(noReports(later(9000))).missed.join(), /searchable/);
  assert.match(fixture(noReports(later(9000)), {SEARCH_LIMIT_MS: '5000'}).missed.join(), /limit 5000 ms/);
});

test('rows that arrive only after the drain deadline are a miss and not a missing report', () => {
  const r = fixture(input => { input.drained = false; input.finalReport = null; });
  assert.equal(r.unfinished, 0);
  assert.deepEqual(r.violations, []);
  assert.match(r.missed.join(), /drain deadline/);
  assert.equal(r.verdict, 'missed');
  assert.equal(fixture(input => { input.finalReport = null; }).verdict, 'failed');
});

test('no claim may pass a row that still waits', () => {
  const r = fixture(({requests}) => { requests.find(q => q.kind === 'claim' && q.to > START).to += 3000; });
  assert.match(r.violations.join(), /claim/);
});

test('no report may confirm a time before which a row is not stored', () => {
  const r = fixture(({reports}) => { reports[0].confirmedThrough += 3000; });
  assert.match(r.violations.join(), /report/i);
  assert.match(fixture(input => { input.finalReport = 'UNVERIFIED'; }).violations.join(), /complete/);
});

test('a run in which no report confirmed anything proves nothing', () => {
  assert.equal(fixture(input => { input.reports[0].confirmedThrough = null; }).verdict, 'unfit');
});

test('a look-up that contradicts the commit times makes the run unfit', () => {
  // The newest event at 32 s has to be a later one than at 12 s.
  const r = fixture(({reports}) => { reports.push({...reports[0], asked: START + 32000, answered: START + 32050}); });
  assert.equal(r.verdict, 'unfit');
});

test('refused rows are accounted for by the quarantine and leave the period unproven', () => {
  const refuse = report => input => {
    input.issued = 2;
    input.rows.push([START * 1000 - 40_000_000_000, 'x_0', 'other'], [START * 1000 - 40_000_000_000, 'x_1', 'other']);
    input.finalPosition = input.rows.length;
    input.requests.push({kind: 'batch', arrived: START + 90000, answered: START + 90001, status: 200, accepted: [], refused: ['x_0', 'x_1'], other: 0});
    input.quarantined = ['x_0', 'x_1'];
    input.refusedReport = report;
  };
  const r = fixture(refuse({status: 'INCOMPLETE', reasons: ['EVENTS_REFUSED']}));
  assert.deepEqual(r.reconciled.end, {generated: 902, accepted: 900, refused: 2, inDelivery: 0, waiting: 0, lost: 0});
  assert.equal(r.verdict, 'pass');
  assert.equal(fixture(refuse({status: 'COMPLETE', reasons: []})).verdict, 'failed');
  const unkept = fixture(input => { refuse({status: 'INCOMPLETE', reasons: ['EVENTS_REFUSED']})(input); input.quarantined.pop(); });
  assert.match(unkept.violations.join(), /quarantine/);
});

test('rows of the collector and of other sessions are named and stay out of the numbers', () => {
  const r = fixture();
  assert.deepEqual(r.otherRows, {collector: 9, others: 1});
});

test('waiting rows and the age of the checkpoint are reported over time', () => {
  const r = fixture();
  const during = r.series.filter(q => q.atMs > 62000 && q.atMs < 70000);
  assert.ok(during.length > 2 && during.every((q, i) => !i || q.waiting.count === during[i - 1].waiting.count + 20
    && q.waiting.oldestMs === during[i - 1].waiting.oldestMs + 2000));
  assert.ok(r.most.checkpointAgeMs > 9000);
});

test('a step of the clock, a late generator and missing samples make a run unfit', () => {
  assert.match(fixture(({samples}) => { samples.at(-1).monotonic -= 900; }).unfit.join(), /clock/);
  assert.match(fixture(({rows}) => { for (const r of rows.slice(120, 180)) r[0] += 1_500_000; }).unfit.join(), /late/);
  assert.match(fixture(input => { input.samples = input.samples.slice(-1); }).unfit.join(), /checkpoint/);
});

test('a defect counts before an unfit run, and that before a miss', () => {
  assert.deepEqual(['pass', 'failed', 'missed', 'unfit'].map(exitCode), [0, 1, 3, 4]);
});
