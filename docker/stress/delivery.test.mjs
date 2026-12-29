import assert from 'node:assert/strict';
import test from 'node:test';
import {consistent, destinations} from './delivery.mjs';
import {plan, settings} from './schedule.mjs';

const on = {DELIVERY: '1'};

test('delivery is off unless it is asked for', () => {
  assert.equal(settings({}).delivery, null);
  assert.throws(() => settings({DELIVERY: 'yes'}), /DELIVERY must be 0..1/);
});

test('one customer is never approved and the others have healthy receivers', () => {
  const {delivery} = settings(on);
  assert.deepEqual(delivery.receivers, {'load-02': 'unapproved'});
  assert.deepEqual([delivery.limitMs, delivery.cooldownSeconds, delivery.copies], [30000, 0, 1]);
});

test('faults are given by kind and customer numbers', () => {
  const {receivers} = settings({...on, RECEIVERS: 'hang=3-5,16 refuse=6 partial=1'}).delivery;
  assert.deepEqual(receivers, {'load-02': 'unapproved', 'load-03': 'hang', 'load-04': 'hang', 'load-05': 'hang',
    'load-16': 'hang', 'load-06': 'refuse', 'load-01': 'partial'});
  const many = settings({...on, TENANTS: '100', RECEIVERS: 'hang=3-11 slow=100', ALERTING_COPIES: '2'}).delivery;
  assert.equal(Object.values(many.receivers).filter(kind => kind === 'hang').length, 9);
  assert.equal(many.receivers['load-100'], 'slow');
  assert.equal(many.copies, 2);
});

test('faults that cannot be kept are refused', () => {
  for (const RECEIVERS of ['explode=3', 'hang', 'hang=0', 'hang=17', 'hang=5-3', 'hang=3 slow=3', 'hang=2', 'hang=1,3-16', 'hang=3;x']) {
    assert.throws(() => settings({...on, RECEIVERS}), /RECEIVERS/, RECEIVERS);
  }
  assert.throws(() => settings({...on, RECEIVER_SLOW_MS: '-1'}), /RECEIVER_SLOW_MS/);
});

test('a run too short for a 95% figure of the smallest customer is refused', () => {
  const at = seconds => plan(settings({...on, RATE: '1000', LARGEST_PERCENT: '40', MEASURE_SECONDS: String(seconds)}));
  assert.throws(() => at(40), /MEASURE_SECONDS must be at least 53, so that every customer has 20 alerts/);
  assert.ok(at(53));
  // Without delivery nothing needs that many alerts.
  assert.ok(plan(settings({RATE: '1000', LARGEST_PERCENT: '40', MEASURE_SECONDS: '40'})));
  assert.throws(() => plan(settings({...on, RATE: '20000', BATCH: '500', MEASURE_SECONDS: '900', TENANTS: '100', LARGEST_PERCENT: '10'})), /alerts/);
});

test('every customer has a destination of its own, also the one without approval', () => {
  const d = destinations(settings({...on, RECEIVERS: 'hang=3 partial=4 slow=5'}));
  const webhooks = d.webhooks.split(',');
  assert.equal(webhooks.length, 16);
  assert.equal(webhooks[1], 'load-02=https://receivers:8443/load-02');
  assert.equal(new Set(webhooks).size, 16);
  assert.equal(d.emails, 'load-04=load-04@example.invalid');
  // The runner does not wait for alerts of these.
  assert.deepEqual(d.unreliable, ['load-03', 'load-05']);
});

test('the recorded state of an alert has to fit the approval', () => {
  const alert = (delivery, notifiedChannels = '', deliveredAt = null, ruleChannels = 'slack') =>
    ({delivery, notifiedChannels, deliveredAt, ruleChannels});
  const time = '2026-01-01T00:00:00Z';
  for (const approved of [true, false]) {
    assert.ok(consistent(alert('FAILED'), approved));
    assert.ok(consistent(alert('SUPPRESSED'), approved));
    assert.ok(!consistent(alert('SUPPRESSED', 'slack', time), approved));
    assert.ok(!consistent(alert('FAILED', 'slack', time), approved));
    assert.ok(!consistent(alert('FAILED', '', time), approved));
    assert.ok(!consistent(alert('SENT'), approved));
    assert.ok(!consistent(alert('SENT', 'slack'), approved));
    assert.ok(!consistent(alert(undefined), approved));
    // No e-mail address is ever approved.
    assert.ok(!consistent(alert('SENT', 'slack,email', time, 'slack,email'), approved));
    assert.ok(!consistent(alert('PARTIAL', 'slack', time), approved));
    assert.equal(consistent(alert('SENT', 'slack', time), approved), approved);
    assert.equal(consistent(alert('PARTIAL', 'slack', time, 'slack,email'), approved), approved);
    assert.equal(consistent(alert('PENDING'), approved), approved);
  }
});
