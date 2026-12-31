import assert from 'node:assert/strict';
import test from 'node:test';
import {settings} from './schedule.mjs';
import {exitCode, score} from './score.mjs';

const START = 1_700_000_000_000;
const DATABASE = 40, RECEIVER = 15; // How far each clock is ahead of the loader.
const customers = ['load-01', 'load-02', 'load-03', 'load-04'];

// Four customers with 25 batches of 100, so 25 exports each. Every event is
// published after 1.5 s. Every alert is recorded at 1.6 s, confirmed at 1.7 s
// and settled at 1.71 s after the first attempt.
function fixture(change = () => {}, env = {}) {
  const s = {...settings({DELIVERY: '1', MEASURE_SECONDS: '60', WARMUP_SECONDS: '1', ...env}), customers: customers.length};
  const run = {startedAtMs: START, endMs: 26000, batches: [], lookupsByGateway: [2]};
  const stored = [], alerts = [['taken', START + 40000 + DATABASE]], receipts = [{violations: {}, forgotten: 0}];
  for (const customer of customers) {
    for (let i = 0; i < 25; i++) {
      const due = 1000 + i * 1000, at = START + due;
      run.batches.push({customer, kind: 'ordinary', first: i * 100, count: 100, phase: 'steady', due,
        attempted: due, accepted: due + 100, attempts: 1, refusals: {}, ownDelay: 1,
        copy: 0, tried: [1], answered: [1], acceptedBy: 0});
      stored.push([customer, i * 100, at + 1000 + DATABASE, at + 1500 + DATABASE, 100]);
      const id = customer + '#' + i, approved = customer !== 'load-02';
      alerts.push(['alert', customer, 'evt-' + i * 100, id, approved ? 'SENT' : 'FAILED', 1, at + 1600 + DATABASE,
        approved ? at + 1710 + DATABASE : null]);
      const arrived = at + 1690 + RECEIVER;
      if (approved) receipts.push([customer, id, arrived, arrived, 1, arrived + 10, 1]);
    }
  }
  const same = offsetMs => ({before: {offsetMs, uncertaintyMs: 2}, after: {offsetMs, uncertaintyMs: 2}});
  // The receiver compares its clock with the database once a second.
  const clockSamples = Array.from({length: 45}, (_, i) =>
    ({at: START - 1000 + i * 1000 + RECEIVER, offsetMs: DATABASE - RECEIVER, uncertaintyMs: 2}));
  const times = [...Array(13)].map((_, i) => 1000 + i * 2000);
  const input = {
    settings: s, project: 'p', stored, aside: [], run, alerts, receipts,
    samples: times.map(t => ({at: START + t + DATABASE, customers: {'load-03': [0, 0, 0, 0, 2, 700]}})),
    clocks: same(DATABASE), clockSamples,
    stats: times.map(t => `${(START + t) / 1000}\tp-postgres-1\t50.0%\t100MiB / 384MiB\n`).join(''),
    machine: {cpus: 8, samples: times.map(at => ({at, busy: 50, stolen: 0}))},
    reader: {fromMs: 10, toMs: 990, requests: 20, retries: 0, byGateway: [20]}, analyzed: [],
    lookups: [{customer: 'load-01', first: 0, started: 1110, lastMissing: 1900, found: 2100, ended: 2100, errors: {}}]
  };
  const alert = (customer, i) => alerts.find(a => a[1] === customer && a[2] === 'evt-' + i * 100);
  const receipt = (customer, i) => receipts.find(r => r[0] === customer && r[1] === customer + '#' + i);
  const lose = (customer, i, state, attempts = 1) => {
    const row = alert(customer, i);
    [row[4], row[5]] = [state, attempts];
    // One of its channels took a partly delivered alert.
    if (state === 'PARTIAL') return;
    row[7] = null;
    if (receipt(customer, i)) receipts.splice(receipts.indexOf(receipt(customer, i)), 1);
  };
  change({...input, input, alert, receipt, lose});
  return score(input);
}

test('a required alert is measured from the first attempt to the confirmation of its receiver', () => {
  const r = fixture(({run}) => { for (const b of run.batches) b.due -= 60; });
  assert.deepEqual([r.missed, r.unfit, r.delivery.breaches], [[], [], []]);
  assert.equal(r.verdict, 'pass');
  const own = r.delivery.customers['load-03'];
  assert.equal(own.receiver, 'healthy');
  assert.equal(own.steady.required, 25);
  assert.equal(own.steady.delivered.fromFirstAttempt.p95, 1700);
  assert.equal(own.steady.delivered.fromSchedule.p95, 1760);
  assert.equal(own.steady.recordedToConfirmed.p50, 100);
  assert.deepEqual(r.delivery.check, {compared: 75, contradicted: 0, unchecked: 0, settledLate: 0, maxMsAfterConfirmation: 10, mostAllowedMs: 4});
  // The queues are empty once the last alert was delivered.
  assert.equal(r.emptyAfterMs, 700);
  assert.deepEqual(r.queues[0].undelivered, {count: 2, oldestMs: 700, worst: {customer: 'load-03', count: 2, oldestMs: 700}});
});

test('the customer without approval has no required alert and is listed apart', () => {
  const {delivery} = fixture();
  const own = delivery.customers['load-02'];
  assert.deepEqual([own.receiver, own.failed, own.delivered, own.steady.required], ['unapproved', 25, 0, 0]);
  assert.equal(delivery.healthy.required, 75);
  assert.equal(delivery.unapproved.failed, 25);
});

test('undelivered alerts of a healthy receiver are misses, whatever became of them', () => {
  const states = {FAILED: 'failed', PARTIAL: 'partial', PENDING: 'pending'};
  for (const [state, field] of Object.entries(states)) {
    const r = fixture(({lose}) => { lose('load-03', 4, state); lose('load-03', 5, state); });
    assert.equal(r.delivery.customers['load-03'][field], 2);
    assert.equal(r.delivery.customers['load-03'].steady.delivered.fromFirstAttempt.p95, null);
    assert.equal(r.verdict, 'missed');
    assert.match(r.missed.join(), /load-03: 95% of required alerts delivered never, limit 30000 ms/);
    assert.match(r.missed.join(), /2 required alerts were not delivered to a healthy receiver/);
    assert.equal(r.delivery.waiting, state === 'PENDING' ? 2 : 0);
    assert.equal(r.emptyAfterMs === null, state === 'PENDING');
  }
});

test('one undelivered alert fails the run although 95% arrived', () => {
  const r = fixture(({lose}) => lose('load-03', 4, 'FAILED'));
  assert.equal(r.delivery.customers['load-03'].steady.delivered.fromFirstAttempt.p95, 1700);
  assert.deepEqual(r.missed, ['1 required alerts were not delivered to a healthy receiver']);
});

test('an alert that was never recorded is a miss', () => {
  const r = fixture(({alerts, receipts, alert, receipt}) => {
    alerts.splice(alerts.indexOf(alert('load-04', 3)), 1);
    receipts.splice(receipts.indexOf(receipt('load-04', 3)), 1);
  });
  assert.equal(r.delivery.customers['load-04'].notRecorded, 1);
  assert.equal(r.delivery.waiting, 1);
  assert.equal(r.verdict, 'missed');
});

test('an alert that was never recorded is a miss for every kind of customer', () => {
  const gone = (customer, env) => fixture(({alerts, receipts, alert, receipt, lose}) => {
    if (env) for (let i = 0; i < 25; i++) lose(customer, i, 'PENDING');
    alerts.splice(alerts.indexOf(alert(customer, 3)), 1);
    if (receipt(customer, 3)) receipts.splice(receipts.indexOf(receipt(customer, 3)), 1);
  }, env);
  for (const r of [gone('load-02'), gone('load-03', {RECEIVERS: 'hang=3'})]) {
    assert.deepEqual([r.verdict, r.missed.slice(0, 1), r.emptyAfterMs], ['missed', ['1 required alerts did not finish before the drain deadline'], null]);
  }
});

test('an alert that is in the database twice stops the scoring', () => {
  assert.throws(() => fixture(({alerts, alert}) => alerts.push(alert('load-03', 3).with(3, 'another'))), /holds an alert twice/);
});

test('a late alert misses the limit, and the limit is a setting', () => {
  const late = ({alerts, alert, receipt, clockSamples}) => {
    // The database is read once all alerts have arrived.
    alerts[0][1] += 20000;
    for (let i = 0; i < 20; i++) clockSamples.push({...clockSamples.at(-1), at: clockSamples.at(-1).at + 1000});
    for (const i of [7, 8]) {
      alert('load-04', i)[7] += 40000;
      receipt('load-04', i)[5] += 40000;
    }
  };
  assert.match(fixture(late).missed.join(), /load-04: 95% of required alerts delivered within 41700 ms, limit 30000 ms/);
  assert.equal(fixture(late, {DELIVERY_LIMIT_MS: '60000'}).verdict, 'pass');
});

// Alerts of one customer are recorded a second apart.
const suppress = (customer, first, last) => ({lose}) => { for (let i = first; i <= last; i++) lose(customer, i, 'SUPPRESSED', 0); };

test('alerts suppressed by the cooldown are counted and not required', () => {
  const r = fixture(suppress('load-01', 1, 5), {COOLDOWN_SECONDS: '6'});
  assert.equal(r.verdict, 'pass');
  const own = r.delivery.customers['load-01'];
  assert.deepEqual([own.alerts, own.suppressed, own.steady.required], [25, 5, 20]);
  assert.equal(r.delivery.healthy.suppressed, 5);
});

test('too few required alerts for a 95% figure make the run unfit', () => {
  const r = fixture(suppress('load-01', 1, 6), {COOLDOWN_SECONDS: '7'});
  assert.equal(r.verdict, 'unfit');
  assert.match(r.unfit.join(), /load-01 had 19 required alerts in the scored time, 20 are needed/);
});

test('without a cooldown every suppressed alert is a miss', () => {
  const r = fixture(suppress('load-01', 3, 4));
  assert.equal(r.verdict, 'missed');
  assert.match(r.missed.join(), /2 required alerts were not delivered to a healthy receiver/);
  assert.match(r.missed.join(), /2 alerts were suppressed without a cooldown that explains it/);
  const own = r.delivery.customers['load-01'];
  assert.deepEqual([own.suppressed, own.wronglySuppressed, own.steady.required], [0, 2, 25]);
  assert.equal(own.steady.delivered.fromFirstAttempt.p95, null);
});

test('a suppressed alert needs an earlier alert of its customer within the cooldown', () => {
  const wrong = (change, seconds = '5') => fixture(change, {COOLDOWN_SECONDS: seconds}).delivery.customers['load-01'].wronglySuppressed;
  assert.equal(wrong(suppress('load-01', 1, 4)), 0);
  // The cooldown is over after exactly five seconds. A suppressed alert does not extend it.
  assert.equal(wrong(suppress('load-01', 1, 6)), 2);
  // Nothing was raised before the first one.
  assert.equal(wrong(suppress('load-01', 0, 0)), 1);
  // Alerts of one batch are recorded at the same time, in any order.
  const together = ({alerts, alert, lose}) => {
    lose('load-01', 8, 'SUPPRESSED', 0);
    alert('load-01', 8)[6] = alert('load-01', 9)[6];
    alerts.reverse();
  };
  assert.equal(wrong(together, '1'), 0);
  assert.equal(wrong(together, '0'), 1);
});

test('a wrongly suppressed alert is a miss for every kind of customer', () => {
  for (const customer of ['load-02', 'load-04']) {
    const r = fixture(suppress(customer, 3, 3), {RECEIVERS: 'hang=4'});
    assert.deepEqual(r.missed, ['1 alerts were suppressed without a cooldown that explains it'], customer);
  }
});

test('misses of a deliberately faulty receiver are reported and not judged', () => {
  const r = fixture(({lose, receipts}) => {
    for (let i = 0; i < 25; i++) lose('load-04', i, i ? 'PENDING' : 'FAILED', 2);
    receipts.push(['load-04', 'load-04#1', START + 3000, START + 25000, 2, null, 0]);
  }, {RECEIVERS: 'hang=4'});
  assert.equal(r.verdict, 'pass');
  const own = r.delivery.customers['load-04'];
  assert.deepEqual([own.receiver, own.pending, own.failed, own.mostAttempts, own.requests], ['hang', 24, 1, 2, 2]);
  assert.equal(own.steady.delivered.fromFirstAttempt.p95, null);
  assert.deepEqual([r.delivery.faulty.required, r.delivery.faulty.pending, r.delivery.faulty.failed], [25, 24, 1]);
  assert.equal(r.delivery.healthy.required, 50);
  assert.equal(r.delivery.waiting, 0);
  assert.equal(r.emptyAfterMs, 700);
});

test('any delivery to the wrong place is a hard failure', () => {
  const breach = (change, reason) => {
    const r = fixture(change);
    assert.equal(r.verdict, 'breach');
    assert.match(r.delivery.breaches.join(), reason);
  };
  breach(({receipts}) => { receipts[0].violations['unapproved destination'] = 3; }, /3 requests: unapproved destination/);
  breach(({receipts}) => receipts.push(['load-02', 'load-02#1', START, START, 1, null, 0]), /unapproved customer/);
  breach(({receipt}) => { receipt('load-03', 1)[0] = 'load-04'; }, /belongs to another customer/);
  breach(({receipts}) => receipts.push(['load-03', 'nobody', START, START, 1, START, 1]), /not in the database/);
  breach(({alert}) => { alert('load-02', 1)[4] = 'SENT'; }, /unapproved customer/);
  breach(({receipts, receipt}) => receipts.splice(receipts.indexOf(receipt('load-03', 1)), 1), /without a confirmation/);
  breach(({receipt}) => { receipt('load-03', 1)[6] = 2; }, /more often than it was sent/);
  breach(({receipts}) => { receipts[0].forgotten = 1; }, /did not remember/);
});

test('a second confirmation after a second attempt is reported', () => {
  const r = fixture(({alert, receipt}) => { alert('load-03', 1)[5] = 2; receipt('load-03', 1)[6] = 2; });
  assert.equal(r.verdict, 'pass');
  assert.equal(r.delivery.customers['load-03'].deliveredAgain, 1);
});

test('what the receiver saw after the database was read is left out', () => {
  const later = START + 41000 + RECEIVER;
  const r = fixture(({receipts, receipt}) => {
    receipts.push(['load-03', 'recorded later', later, later, 1, later, 1]);
    Object.assign(receipt('load-04', 1), {3: later, 6: 2});
  });
  assert.equal(r.verdict, 'pass');
});

test('a delivery that was recorded before its confirmation is found', () => {
  const early = fixture(({alert}) => { alert('load-03', 1)[7] -= 20; });
  assert.equal(early.verdict, 'unfit');
  assert.deepEqual(early.unfit, ['1 deliveries were recorded before the receiver confirmed them']);
  const slow = fixture(({alert}) => { alert('load-03', 1)[7] += 3000; });
  assert.equal(slow.delivery.check.settledLate, 1);
});

// The clock of the database steps at these times, in ms after the start. Everything
// that it recorded and every later sample move with it, as in a saved run of 4,000 events/s.
const STEPS = [[6000, -2.2], [12500, 2.1], [18250, -1.2]];
const moved = (steps, uncertaintyMs = 0.5) => ({alerts, clockSamples}) => {
  const by = at => steps.reduce((all, [from, step]) => at >= START + from ? all + step : all, 0);
  for (const a of alerts) {
    if (a[0] === 'taken') { a[1] += by(a[1]); continue; }
    a[6] += by(a[6] - DATABASE);
    // Recorded 0.4 ms after the confirmation, so that the steps are larger than the delay.
    if (a[7] !== null) a[7] += by(a[7] - DATABASE) - 9.6;
  }
  for (const c of clockSamples) Object.assign(c, {offsetMs: c.offsetMs + by(c.at - RECEIVER), uncertaintyMs});
};

test('small steps of a clock do not make a healthy run unfit, and they are reported', () => {
  const r = fixture(moved(STEPS));
  assert.deepEqual([r.verdict, r.unfit, r.delivery.breaches], ['pass', [], []]);
  assert.equal(r.delivery.check.contradicted, 0);
  assert.deepEqual(r.delivery.clock.changes.map(c => [c.atMs, c.byMs]), [[5998, -2.2], [13000, 2.1], [18999, -1.2]]);
  assert.equal(r.delivery.customers['load-03'].steady.delivered.fromFirstAttempt.p95, 1700);
});

test('steps do not hide a delivery that was recorded too early', () => {
  // The alerts of batch 5 are confirmed after 7.7 s, between two samples that agree.
  const early = by => fixture(input => { moved(STEPS)(input); input.alert('load-03', 5)[7] -= by; });
  // Recorded 0.4 ms after its confirmation, with an uncertainty of 0.5 ms.
  assert.equal(early(0.8).delivery.check.contradicted, 0);
  const found = early(1.5);
  assert.equal(found.delivery.check.contradicted, 1);
  assert.equal(found.verdict, 'unfit');
  // Batch 10 is confirmed after 12.7 s, right after a step. Only there is the step part of the uncertainty.
  const near = by => fixture(input => { moved(STEPS)(input); input.alert('load-03', 10)[7] -= by; }).delivery.check.contradicted;
  assert.deepEqual([near(2.5), near(3.5)], [0, 1]);
});

test('missing or broken samples of the clock make a run unfit', () => {
  const unfit = change => {
    const r = fixture(({clockSamples}) => change(clockSamples));
    assert.equal(r.verdict, 'unfit');
    return r.unfit.join();
  };
  assert.match(unfit(c => { c.length = 0; }), /clock.* never compared/);
  assert.match(unfit(c => c.splice(10, 6)), /not compared for 7 s/);
  // Only the first and the last, as before the samples during the run.
  assert.match(unfit(c => c.splice(1, c.length - 2)), /not compared for 44 s/);
  assert.match(unfit(c => c.splice(0, 6)), /not compared from the first alert to the reading of the database/);
  assert.match(unfit(c => c.splice(38)), /not compared from the first alert to the reading of the database/);
  assert.match(unfit(c => { c[7].offsetMs = null; }), /1 comparisons of the clocks are broken/);
  // An inexact answer cannot excuse anything. Many in a row are a gap.
  assert.match(unfit(c => { for (const s of c.slice(5, 15)) s.uncertaintyMs = 80; }), /not compared for 11 s/);
});

test('a large step makes a run unfit instead of excusing what happens near it', () => {
  const r = fixture(moved([[7500, 60]]));
  assert.match(r.unfit.join(), /3 deliveries cannot be checked, because a clock moved too far near them or was not compared/);
  assert.equal(r.delivery.check.contradicted, 0);
  assert.match(fixture(moved([[7500, 400]])).unfit.join(), /clocks of receivers and database moved 400 ms apart/);
});

test('steps do not change what counts as before the reading of the database', () => {
  // The database read at 40 s. Its clock stepped back just before.
  const back = [[39500, -8]];
  const around = ms => fixture(input => {
    moved(back)(input);
    const at = START + ms + RECEIVER;
    input.receipts.push(['load-03', 'unknown', at, at, 1, at, 1]);
  });
  assert.equal(around(40001).verdict, 'pass');
  assert.equal(around(39000).verdict, 'breach');
  assert.equal(around(39980).verdict, 'breach');
});

test('samples that end early or are missing do not hide a proven breach', () => {
  const judge = (samples, change) => fixture(input => { input.clockSamples.splice(samples); change(input); });
  // The database is read at 40 s. The samples end at 9 s, or there are none.
  for (const samples of [10, 0]) {
    const stranger = ms => judge(samples, ({receipts}) => {
      const at = START + ms + RECEIVER;
      receipts.push(['load-03', 'unknown', at, at, 1, at, 1]);
    });
    assert.equal(stranger(20000).verdict, 'breach');
    assert.match(stranger(20000).delivery.breaches.join(), /not in the database/);
    // So close to the reading nobody can tell which came first.
    assert.equal(stranger(38000).verdict, 'unfit');
    assert.equal(stranger(41000).verdict, 'unfit');
    const again = judge(samples, ({receipt}) => { receipt('load-03', 15)[6] = 2; });
    assert.match(again.delivery.breaches.join(), /more often than it was sent/);
    assert.deepEqual([judge(samples, () => {}).verdict, judge(samples, () => {}).delivery.breaches], ['unfit', []]);
  }
});

test('the first minute of the alerts is reported separately', () => {
  const r = fixture(({run}) => { for (const b of run.batches) if (b.first >= 1000) b.due += 60000; });
  assert.equal(r.delivery.customers['load-03'].firstMinute.required, 10);
  assert.equal(r.delivery.customers['load-03'].steady.required, 25);
});

test('alerts that wait when scoring begins are a backlog, and the last one ends the drain', () => {
  const r = fixture(({alert, receipt}) => {
    // Recorded after 7.6 s and confirmed after 14 s.
    alert('load-03', 5)[7] += 6300;
    receipt('load-03', 5)[5] += 6300;
  }, {WARMUP_SECONDS: '11'});
  assert.deepEqual(r.customers['load-03'].atStart.undelivered, {count: 1, oldestMs: 3400});
  assert.deepEqual([r.customers['load-03'].atStart.backlog, r.customers['load-04'].atStart.backlog], [true, false]);
  assert.match(r.notes.join(), /load-03 had a backlog or was behind schedule when scoring began/);
  assert.equal(r.drain.queues.undelivered.afterMs, 700);
});

test('an alerting service that lags is a backlog, and it counts for the drain and the empty queues', () => {
  // Every alert is recorded and delivered 9 s later. Its events were published in time.
  const late = ({alerts, receipts, samples}) => {
    for (const [i, a] of alerts.entries()) if (i) { a[6] += 9000; if (a[7] !== null) a[7] += 9000; }
    for (const r of receipts.slice(1)) for (const i of [2, 3, 5]) r[i] += 9000;
    samples.push({...samples.at(-1), at: samples.at(-1).at + 2000});
  };
  const r = fixture(late, {WARMUP_SECONDS: '11'});
  // Those due from 1 s to 9 s were published by 10.5 s. The first of them is recorded at 11.6 s.
  assert.deepEqual(r.customers['load-03'].atStart.unrecorded, {count: 9, oldestMs: 8500});
  // Alerts are also recorded for a customer without an approved destination.
  assert.equal(r.customers['load-02'].atStart.backlog, true);
  assert.deepEqual(r.drain.queues.unrecorded, {most: 36, oldestMs: 8500, afterMs: 9600, customer: 'load-01'});
  assert.equal(r.emptyAfterMs, 9700);
  const burst = fixture(late, {MEASURE_SECONDS: '20', BURST_RATE: '3000', BURST_SECONDS: '4', AFTER_BURST_SECONDS: '10', EMPTY_LIMIT_SECONDS: '5'});
  assert.match(burst.missed.join(), /Alerts to be recorded were drained 10600 ms after the burst, limit 5000 ms/);
});

test('the peak of the alert queue leaves out the same customers as its drain time', () => {
  const r = fixture(({lose, samples}) => {
    for (let i = 0; i < 25; i++) lose('load-04', i, 'PENDING', 2);
    for (const s of samples) s.customers['load-04'] = [0, 0, 0, 0, 25, 20000];
  }, {RECEIVERS: 'hang=4'});
  const {most, oldestMs, afterMs} = r.drain.queues.undelivered;
  assert.deepEqual([most, oldestMs, afterMs], [0, 0, 700]);
  // The samples keep all of them.
  assert.equal(r.queues[0].undelivered.count, 27);
});

test('an alert that no sent event explains stops the scoring', () => {
  assert.throws(() => fixture(({alerts}) => alerts.push(['alert', 'load-01', 'evt-7', 'x', 'SENT', 1, START, START])), /no sent event/);
});

test('a breach has the exit code of a failed check', () => {
  assert.equal(exitCode('breach'), 1);
});

test('the alerts of a loss are judged by themselves', () => {
  const at = ms => new Date(START + ms).toISOString();
  const run = change => fixture(input => {
    input.settings.losses.planned = [{service: 'alerting', copy: 1, atSeconds: 20}];
    input.input.losses = [{service: 'alerting', copy: 1, killedAt: at(20500), startedAt: at(50500), healthyAt: at(60000)}];
    input.settings.delivery.limitMs = 5000;
    change?.(input);
  }, {ALERTING_COPIES: '2'});
  const calm = run();
  assert.deepEqual([calm.missed, calm.unfit], [[], []]);
  assert.deepEqual(calm.judged[1].worst.delivered, {customer: 'load-01', p95: 1700});
  // One alert of 25 is late, but it is one of the six that the loss affected.
  const late = run(({alert, receipt}) => {
    for (const field of [6, 7]) alert('load-03', 22)[field] += 7000;
    for (const field of [2, 3, 5]) receipt('load-03', 22)[field] += 7000;
  });
  assert.deepEqual(late.missed, ['load-03, while copy 1 of alerting was lost: 95% of required alerts delivered within 8700 ms, limit 5000 ms']);
  // Neither rule for a loss allows that an alert is never recorded, also if nobody would have received it.
  const {lossRules} = run(({alerts, alert}) => alerts.splice(alerts.indexOf(alert('load-02', 3)), 1));
  for (const {verdict, missed} of Object.values(lossRules)) {
    assert.equal(verdict, 'missed');
    assert.ok(missed.includes('1 required alerts did not finish before the drain deadline'));
  }
});
