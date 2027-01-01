import assert from 'node:assert/strict';
import test from 'node:test';
import {atStart, drained, peaks} from './backlog.mjs';

// Due, first sent, accepted, stored and published, in ms.
const batch = (due, attempted, accepted, stored, published, customer = 'load-01') =>
  ({customer, count: 100, due, attempted, accepted, groups: [{stored, published, count: 100}]});
const alert = (due, recorded, confirmed, {published = recorded, awaited = true, customer = 'load-01'} = {}) =>
  ({customer, due, published, recorded, confirmed, awaited});

test('work that is under way when scoring begins is not a backlog', () => {
  const state = atStart([batch(9000, 9000, 9100, 9900, 10400), batch(9900, 9900, 10050, 10500, 10700), batch(10000, 10000, 10100, 10200, 10300)], [], 10000);
  assert.deepEqual(state, {backlog: false, behindScheduleMs: 0, clearedAfterMs: 700, unaccepted: {count: 100, oldestMs: 100},
    unstored: {count: 0, oldestMs: 0}, unpublished: {count: 100, oldestMs: 100}, unrecorded: {count: 0, oldestMs: 0}, undelivered: {count: 0, oldestMs: 0}});
});

test('each queue and a late sender count as a backlog of their own', () => {
  const at = (batches, alerts = []) => atStart(batches, alerts, 10000);
  const late = at([batch(5000, 10500, 10600, 10700, 10800)]);
  assert.deepEqual([late.backlog, late.behindScheduleMs, late.unaccepted.oldestMs], [true, 5000, 5000]);
  // A refused batch was sent in time.
  const refused = at([batch(5000, 5000, 10600, 10700, 10800)]);
  assert.deepEqual([refused.backlog, refused.behindScheduleMs], [true, 0]);
  assert.deepEqual(at([batch(5000, 5000, 5100, 10700, 10800)]).unstored, {count: 100, oldestMs: 4900});
  const unpublished = at([batch(5000, 5000, 5100, 5200, 30800)]);
  assert.deepEqual([unpublished.backlog, unpublished.unpublished, unpublished.clearedAfterMs], [true, {count: 100, oldestMs: 4800}, 20800]);
  const undelivered = at([batch(5000, 5000, 5100, 5200, 5300)], [alert(5000, 5400, 12000), alert(5000, 5400, 5500)]);
  assert.deepEqual([undelivered.backlog, undelivered.undelivered, undelivered.clearedAfterMs], [true, {count: 1, oldestMs: 4600}, 2000]);
});

test('what never finished is a backlog that never cleared', () => {
  const state = atStart([batch(5000, 5000, 5100, null, null), batch(9000, null, null, null, null)], [], 10000);
  assert.deepEqual([state.backlog, state.clearedAfterMs, state.behindScheduleMs], [true, null, 1000]);
  assert.deepEqual([state.unaccepted.count, state.unstored.count, state.unpublished.count], [100, 100, 0]);
});

test('each queue has its own drain time and last customer', () => {
  const batches = [batch(9000, 9000, 11000, 13000, 40000), batch(9900, 9900, 12000, 12500, 13000, 'load-02')];
  assert.deepEqual(drained(batches, [alert(9000, 40100, 41000)], 10000), {
    unaccepted: {afterMs: 2000, customer: 'load-02'}, unstored: {afterMs: 3000, customer: 'load-01'},
    unpublished: {afterMs: 30000, customer: 'load-01'}, unrecorded: {afterMs: 30100, customer: 'load-01'},
    undelivered: {afterMs: 31000, customer: 'load-01'}});
  assert.deepEqual(drained([batch(1, 1, 2, 3, 4)], [], 10000).unpublished, {afterMs: 0, customer: null});
  assert.deepEqual(drained([batch(1, 1, 2, 3, null)], [], 10000).unpublished, {afterMs: null, customer: 'load-01'});
});

test('under a load that goes on, a queue has drained once nothing waits long in it', () => {
  const burst = batch(9000, 9000, 9100, 9200, 14000);
  // Later events that wait behind the burst belong to its drain. Those that pass quickly do not.
  const behind = batch(12000, 12000, 12100, 12200, 15000), quick = batch(30000, 30000, 30100, 30200, 30900);
  assert.equal(drained([burst, quick], [], 10000).unpublished.afterMs, 4000);
  assert.equal(drained([burst, behind, quick], [], 10000).unpublished.afterMs, 5000);
});

test('an alert waits to be recorded from the publication of its event', () => {
  const published = Array.from({length: 100}, (_, i) => batch(i * 1000, i * 1000, i * 1000, i * 1000 + 500, i * 1000 + 1000));
  const late = published.map(b => alert(b.due, b.due + 61000, b.due + 61100, {published: b.due + 1000}));
  const state = atStart(published, late, 70000);
  assert.deepEqual([state.backlog, state.unrecorded], [true, {count: 59, oldestMs: 59000}]);
  // The service never catches up, so the last late alert ends the drain.
  assert.deepEqual(drained(published, late, 20000).unrecorded, {afterMs: 140000, customer: 'load-01'});
  assert.deepEqual(peaks(late, [70000, 80000, 159500]), {unrecorded: {most: 59, oldestMs: 59500}, undelivered: {most: 0, oldestMs: 0}});
});

test('an alert that was never recorded keeps its queue from draining', () => {
  const own = [batch(1, 1, 2, 3, 4)], lost = alert(1, null, null, {published: 4, awaited: false});
  assert.deepEqual(drained(own, [lost], 10000).unrecorded, {afterMs: null, customer: 'load-01'});
  assert.equal(atStart(own, [lost], 10000).backlog, true);
  // While its batch is not published, the queue before it holds it.
  assert.equal(drained(own, [{...lost, published: null}], 10000).unrecorded.afterMs, 0);
});

test('alerts for which nobody waits are recorded but not in the queue for delivery', () => {
  const own = [batch(1, 1, 2, 3, 4)], hanging = alert(1, 5000, null, {published: 4, awaited: false});
  const state = atStart(own, [hanging], 4000);
  assert.deepEqual([state.unrecorded.count, state.undelivered.count], [1, 0]);
  assert.deepEqual(drained(own, [hanging], 4000).undelivered, {afterMs: 0, customer: null});
});

test('without delivery nothing is said about alerts', () => {
  assert.deepEqual(Object.keys(drained([batch(1, 1, 2, 3, 4)], null, 10)), ['unaccepted', 'unstored', 'unpublished']);
  assert.equal(atStart([batch(1, 1, 2, 3, 4)], null, 10).unrecorded, undefined);
});
