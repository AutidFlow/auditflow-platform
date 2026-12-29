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
  const s = settings({DELIVERY: '1', MEASURE_SECONDS: '60', WARMUP_SECONDS: '1', ...env});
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
  const times = [...Array(13)].map((_, i) => 1000 + i * 2000);
  const input = {
    settings: s, project: 'p', stored, aside: [], run, alerts, receipts,
    samples: times.map(t => ({at: START + t + DATABASE, customers: {'load-03': [0, 0, 0, 0, 2, 700]}})),
    clocks: same(DATABASE), receiverClocks: same(DATABASE - RECEIVER),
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
  assert.deepEqual(r.delivery.check, {compared: 75, contradicted: 0, settledLate: 0, maxMsAfterConfirmation: 10});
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

test('a late alert misses the limit, and the limit is a setting', () => {
  const late = ({alert, receipt}) => {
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

test('the clocks of receiver and database are checked', () => {
  const early = fixture(({alert}) => { alert('load-03', 1)[7] -= 20; });
  assert.equal(early.verdict, 'unfit');
  assert.match(early.unfit.join(), /1 deliveries were recorded before the receiver confirmed them/);
  const drifted = fixture(({receiverClocks}) => { receiverClocks.after.offsetMs += 400; });
  assert.match(drifted.unfit.join(), /clocks of receivers and database/);
  const slow = fixture(({alert}) => { alert('load-03', 1)[7] += 3000; });
  assert.equal(slow.delivery.check.settledLate, 1);
});

test('an alert that no sent event explains stops the scoring', () => {
  assert.throws(() => fixture(({alerts}) => alerts.push(['alert', 'load-01', 'evt-7', 'x', 'SENT', 1, START, START])), /no sent event/);
});

test('a breach has the exit code of a failed check', () => {
  assert.equal(exitCode('breach'), 1);
});
