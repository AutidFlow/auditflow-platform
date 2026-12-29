import assert from 'node:assert/strict';
import test from 'node:test';
import {plan, settings} from './schedule.mjs';

const sends = (p, customer) => [...p.sends(customer)];
const ordinary = (p, customer) => sends(p, customer).filter(b => b.kind === 'ordinary');
const events = list => list.reduce((n, b) => n + b.count, 0);

test('the largest customer sends its share and the others split the rest', () => {
  const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40', WARMUP_SECONDS: '30', MEASURE_SECONDS: '60'}));
  assert.equal(p.largest, 36000);
  assert.equal(p.perTenant, 3600);
  assert.equal(events(ordinary(p, 0)), 36000);
  assert.equal(events(ordinary(p, 15)), 3600);
});

test('without a setting the largest customer sends four times the others', () => {
  const p = plan(settings({RATE: '1900', WARMUP_SECONDS: '40'}));
  assert.equal(p.largest, 4 * p.perTenant);
});

test('arrivals follow the rate, stay in order and do not coincide', () => {
  const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40'}));
  const due = [];
  for (let customer = 0; customer < 16; customer++) {
    const own = sends(p, customer).map(b => b.due);
    assert.deepEqual(own, [...own].sort((a, b) => a - b));
    due.push(...ordinary(p, customer).map(b => b.due));
  }
  assert.ok(Math.max(...due) < p.endMs);
  // Any ten seconds carry 10,000 events, within one batch of each customer.
  for (let t = 0; t < p.endMs; t += 10000) {
    const arrived = 100 * due.filter(d => d >= t && d < t + 10000).length;
    assert.ok(Math.abs(arrived - 10000) <= 1600, `${arrived} events from ${t} ms`);
  }
  assert.equal(new Set(due.slice(-150).map(d => d.toFixed(3))).size, 150);
});

test('a burst follows the steady time at its own rate', () => {
  const p = plan(settings({RATE: '1000', BURST_RATE: '4000', BURST_SECONDS: '10', LARGEST_PERCENT: '40'}));
  assert.equal(p.endMs, 130000);
  const all = Array.from({length: 16}, (_, i) => ordinary(p, i)).flat();
  const inBurst = events(all.filter(b => p.phase(b.due) === 'burst'));
  assert.ok(Math.abs(inBurst - 40000) <= 1600, String(inBurst));
  assert.ok(Math.abs(events(all) - 160000) <= 1600);
});

test('the deliberate repeats follow their originals and stay in the warm-up', () => {
  const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40'}));
  const list = sends(p, 15);
  assert.equal(list[0].kind, 'private');
  assert.deepEqual(list.slice(6, 11).map(b => [b.kind, b.first]), [0, 100, 200, 300, 400].map(n => ['replay', n]));
  assert.ok(list.filter(b => b.kind === 'replay').every(b => p.phase(b.due) === 'warmup'));
  assert.throws(() => plan(settings({RATE: '1000', LARGEST_PERCENT: '40', WARMUP_SECONDS: '5'})), /WARMUP_SECONDS must be at least 14/);
});

test('settings that cannot be kept are refused', () => {
  assert.throws(() => settings({RATE: '10000'}), /BATCH is too small/);
  assert.throws(() => settings({BATCH: '300'}), /must divide/);
  assert.throws(() => settings({LARGEST_PERCENT: '3'}), /equal share/);
  assert.throws(() => settings({BURST_SECONDS: '5'}), /BURST_RATE/);
  assert.throws(() => settings({PAUSE_STAGE: 'everything'}), /PAUSE_STAGE/);
  assert.throws(() => settings({RATE: '1e9'}), /RATE must be/);
  assert.deepEqual(settings({PAUSE_STAGE: 'storage'}).pause, {stage: 'storage', atSeconds: 90, seconds: 0});
});

test('by default the first minute on an empty database is not scored', () => {
  assert.equal(plan(settings({})).phase(59999), 'warmup');
});
