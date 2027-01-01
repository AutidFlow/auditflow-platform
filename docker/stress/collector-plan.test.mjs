import assert from 'node:assert/strict';
import test from 'node:test';
import {plan, settings, statement} from './collector-plan.mjs';

test('the default stops the collector only after the scored rows had time to be collected', () => {
  const s = settings({});
  const p = plan(s);
  assert.deepEqual(p.phases.map(x => [x.name, x.to - x.from]),
    [['warmup', 30000], ['steady', 60000], ['margin', 30000], ['stopped', 30000], ['after', 60000]]);
  assert.equal(p.rows, 210 * s.rate);
  assert.equal(p.phase(p.due(p.rows - 1)), 'after');
  assert.equal(p.phase(p.endMs), undefined);
});

test('the settings of the collector imply its limit', () => {
  assert.ok(Math.abs(plan(settings({})).impliedRowsPerSecond - 666.7) < 0.1);
  assert.equal(plan(settings({COLLECTOR_POLL_MS: '5000', COLLECTOR_BATCH_SIZE: '1000'})).impliedRowsPerSecond, 4000);
});

test('rows follow the rate, whatever becomes of them', () => {
  const p = plan(settings({RATE: '400'}));
  for (const from of [0, 10000, 200000]) {
    const due = Array.from({length: p.rows}, (_, n) => p.due(n)).filter(at => at >= from && at < from + 1000);
    assert.equal(due.length, 400);
  }
});

test('without a stop the load ends with the scored time', () => {
  const p = plan(settings({STOP_SECONDS: '0', MEASURE_SECONDS: '45', WARMUP_SECONDS: '15'}));
  assert.equal(p.endMs, 60000);
  assert.equal(p.of('after').from, p.of('after').to);
});

test('a qualification takes the agreed limits and the settings of the product', () => {
  assert.equal(settings({}).qualification, false);
  assert.equal(settings({RATE: '250', QUALIFICATION: '1', SEARCH_LIMIT_MS: '10000'}).qualification, true);
  assert.throws(() => settings({QUALIFICATION: '1', SEARCH_LIMIT_MS: '20000'}), /QUALIFICATION=1 needs SEARCH_LIMIT_MS=10000$/);
  assert.throws(() => settings({QUALIFICATION: '1', COLLECTOR_POLL_MS: '5000', LATE_LIMIT_MS: '2000'}), /needs LATE_LIMIT_MS=1000 and COLLECTOR_POLL_MS=15000/);
  // Without these the run proves no stop, no catching up or no refused rows.
  for (const [name, value, agreed] of [['STOP_SECONDS', '0', 30], ['CATCH_UP_SECONDS', '0', 60], ['REFUSED_ROWS', '0', 5], ['DRAIN_SECONDS', '3600', 300]]) {
    assert.throws(() => settings({QUALIFICATION: '1', [name]: value}), {message: `QUALIFICATION=1 needs ${name}=${agreed}`});
  }
});

test('settings that cannot answer the question are refused', () => {
  assert.throws(() => settings({RATE: '0'}), /RATE/);
  assert.throws(() => settings({MEASURE_SECONDS: '20'}), /two pauses/);
  assert.throws(() => settings({STOP_SECONDS: '3'}), /STOP_SECONDS/);
  assert.throws(() => settings({COLLECTOR_BATCH_SIZE: '20000'}), /COLLECTOR_BATCH_SIZE/);
});

test('only the alias tells one statement from another', () => {
  assert.equal(statement('r_1').replace('r_1', 'r_2'), statement('r_2'));
});
