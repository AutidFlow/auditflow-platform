import assert from 'node:assert/strict';
import test from 'node:test';
import {atStart, drained} from './backlog.mjs';

// Due, first sent, accepted, stored and published, in ms.
const batch = (due, attempted, accepted, stored, published, customer = 'load-01') =>
  ({customer, count: 100, due, attempted, accepted, groups: [{stored, published, count: 100}]});
const alert = (due, recorded, confirmed, customer = 'load-01') => ({customer, due, recorded, confirmed});

test('work that is under way when scoring begins is not a backlog', () => {
  const state = atStart([batch(9000, 9000, 9100, 9900, 10400), batch(9900, 9900, 10050, 10500, 10700), batch(10000, 10000, 10100, 10200, 10300)], [], 10000);
  assert.deepEqual(state, {backlog: false, behindScheduleMs: 0, clearedAfterMs: 700, unaccepted: {count: 100, oldestMs: 100},
    unstored: {count: 0, oldestMs: 0}, unpublished: {count: 100, oldestMs: 100}, undelivered: {count: 0, oldestMs: 0}});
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
    unpublished: {afterMs: 30000, customer: 'load-01'}, undelivered: {afterMs: 31000, customer: 'load-01'}});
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
