import assert from 'node:assert/strict';
import test from 'node:test';
import {ALLOWANCE_LIMIT_MS, GAP_LIMIT_MS, UNCERTAINTY_LIMIT_MS, track} from './drift.mjs';

// One sample a second. The offset can depend on the time.
const samples = (seconds, offset = () => 0, uncertaintyMs = 0.5) =>
  Array.from({length: seconds + 1}, (_, i) => ({at: i * 1000, offsetMs: offset(i * 1000), uncertaintyMs}));

test('between two samples the offset lies within both', () => {
  const t = track(samples(3, at => at < 2000 ? 10 : 7));
  assert.equal(t.earliest(500), 509.5);
  assert.equal(t.latest(500), 510.5);
  assert.equal(t.allowance(500), 1);
  assert.equal(t.offset(500), 10);
  // The step came at some time between the samples around it.
  assert.deepEqual([t.earliest(1500), t.latest(1500)], [1506.5, 1510.5]);
  assert.equal(t.allowance(1500), 4);
  assert.deepEqual([t.earliest(2500), t.latest(2500)], [2506.5, 2507.5]);
});

test('a step just after a moment also counts for what is recorded a little later', () => {
  const t = track(samples(4, at => at < 3000 ? 10 : 5));
  assert.deepEqual([t.earliest(1990), t.earliest(1999.9)], [1999.5, 2004.5]);
  assert.equal(track(samples(4, at => at < 3000 ? 10 : 0)).earliest(1999), 1999.5);
  // And one just before for what was recorded a little earlier.
  assert.equal(track(samples(4, at => at < 2000 ? 10 : 0)).latest(2001), 2010.5);
});

test('outside the samples nothing is known', () => {
  const t = track(samples(3));
  assert.deepEqual([t.earliest(-1), t.latest(3001), t.allowance(4000)], [null, null, null]);
  // Only for figures of a run that is unfit in any case.
  assert.equal(t.offset(4000), 0);
  const none = track([]);
  assert.deepEqual([none.earliest(1), none.latest(1), none.allowance(1), none.offset(1)], [null, null, null, 0]);
  assert.equal(none.summary.longestGapMs, null);
});

test('the changes of the offset are listed, sudden or slow', () => {
  const steps = track(samples(120, at => at < 30000 ? 1 : at < 62000 ? -1 : 1.2)).summary;
  assert.deepEqual(steps.changes, [{at: 29999, byMs: -2}, {at: 62001.2, byMs: 2.2}]);
  assert.deepEqual([steps.samples, steps.lowestOffsetMs, steps.highestOffsetMs, steps.longestGapMs], [121, -1, 1.2, 1000]);
  // No two neighbours differ by more than their uncertainty.
  assert.ok(track(samples(100, at => at / 10000)).summary.changes.length > 3);
  // Noise within the uncertainty is no change.
  assert.deepEqual(track(samples(50, at => at % 2000 ? 0.3 : -0.3)).summary.changes, []);
});

test('an inexact sample is left out and a broken one is counted', () => {
  const list = samples(10, () => 3);
  list[4].uncertaintyMs = UNCERTAINTY_LIMIT_MS + 1;
  const inexact = track(list);
  assert.deepEqual([inexact.summary.inexact, inexact.summary.broken, inexact.summary.longestGapMs], [1, 0, 2000]);
  assert.equal(inexact.allowance(4000), 1);
  for (const broken of [null, {}, {at: 5000, offsetMs: null, uncertaintyMs: 1}, {at: 5000, offsetMs: 3, uncertaintyMs: -1}, {at: 1, offsetMs: 3, uncertaintyMs: 1}]) {
    const damaged = samples(10, () => 3);
    damaged[5] = broken;
    assert.equal(track(damaged).summary.broken, 1, JSON.stringify(broken));
  }
});

test('the limits stay near the size of the steps that were seen', () => {
  assert.ok(UNCERTAINTY_LIMIT_MS <= 5 && ALLOWANCE_LIMIT_MS <= 25 && GAP_LIMIT_MS <= 5000);
});
