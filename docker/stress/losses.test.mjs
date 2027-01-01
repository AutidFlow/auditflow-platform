import assert from 'node:assert/strict';
import test from 'node:test';
import {affected, happened, loses, lossRule, plannedLosses, unanswered} from './losses.mjs';

const copies = {intake: 3, enrichment: 2, alerting: 2, gateway: 2};
const time = {copies, lostSeconds: 30, fromSeconds: 60, toSeconds: 420};
const planned = (text, change) => plannedLosses(text, {...time, ...change});

test('losses are planned by service, copy and second', () => {
  assert.deepEqual(planned(''), []);
  assert.deepEqual(planned('enrichment=1@160  intake=2@70'),
    [{service: 'intake', copy: 2, atSeconds: 70}, {service: 'enrichment', copy: 1, atSeconds: 160}]);
  for (const text of ['intake', 'intake=2', 'kafka=1@70', 'intake=2@70,gateway=1@200', 'intake=0@70']) {
    assert.throws(() => planned(text), /LOSE takes/, text);
  }
  assert.throws(() => planned('intake=4@70'), /LOSE names copy 4 of intake, which has 3/);
  // Without another copy nothing could take over.
  assert.throws(() => planned('gateway=1@70', {copies: {...copies, gateway: 1}}), /GATEWAY_COPIES must be at least 2/);
});

test('each loss has a minute after the return within the scored time', () => {
  assert.doesNotThrow(() => planned('intake=1@60 intake=2@150 gateway=2@330'));
  assert.throws(() => planned('intake=1@59'), /must begin in 60\.\.330/);
  assert.throws(() => planned('intake=1@331'), /must begin in 60\.\.330/);
  assert.throws(() => planned('intake=1@70 gateway=1@159'), /90 seconds apart/);
  assert.throws(() => planned('intake=1@60', {toSeconds: 100}), /MEASURE_SECONDS must be at least 90/);
});

test('one list says which service loses a copy', () => {
  assert.deepEqual(['intake', 'gateway'].map(s => loses(s, 'intake=2@70 enrichment=1@160')), [true, false]);
  assert.equal(loses('intake', undefined), false);
});

test('the relaxed rule gives only search and the start of sending more time', () => {
  const limits = {acceptMs: 2000, searchMs: 10000, scheduleMs: 2000, clockMs: 250};
  assert.deepEqual(lossRule('strict', limits), limits);
  assert.deepEqual(lossRule('relaxed', limits), {...limits, searchMs: 30000, scheduleMs: 30000});
  // A limit that was set higher on purpose is not lowered.
  assert.equal(lossRule('relaxed', {...limits, searchMs: 40000}).searchMs, 40000);
});

const START = Date.parse('2026-12-30T10:00:00Z');
const at = ms => new Date(START + ms).toISOString().replace('Z', '123456Z');
const plan = [{service: 'intake', copy: 2, atSeconds: 70}];
const row = {service: 'intake', copy: 2, killedAt: at(70400), startedAt: at(100900), healthyAt: at(121000)};

test('a loss counts from the moment at which the engine saw the copy end', () => {
  const {lost, problems} = happened(plan, 30, [row], START);
  assert.deepEqual(problems, []);
  assert.deepEqual(lost, [{service: 'intake', copy: 2, askedMs: 70400, fromMs: 70400, toMs: 130400, startedMs: 100900, healthyMs: 121000}]);
});

test('a request that broke off just before the engine saw the copy end belongs to the loss', () => {
  const {lost, problems} = happened(plan, 30, [{...row, askedAt: at(70050)}], START);
  assert.deepEqual([problems, lost[0].askedMs, lost[0].fromMs], [[], 70050, 70400]);
  const batch = ended => ({customer: 'load-01', kind: 'ordinary', first: 0, count: 500, unanswered: [[69800, ended, 1]]});
  assert.deepEqual(unanswered([batch(70390)], lost), {repeated: [['load-01', 0, 500, 1]], unexplained: 0});
  // Before the copy was told to end, nothing explains it.
  assert.deepEqual(unanswered([batch(70049)], lost), {repeated: [], unexplained: 1});
});

test('a loss that did not go as planned makes the run worthless', () => {
  const problems = rows => happened(plan, 30, rows, START).problems.join();
  assert.match(problems([]), /Copy 2 of intake was not lost as planned/);
  assert.match(problems([{...row, killedAt: at(76000), startedAt: at(106000)}]), /was lost 6 s after its time/);
  assert.match(problems([{...row, startedAt: at(120000)}]), /was away for 50 s instead of 30 s/);
  assert.match(problems([{...row, healthyAt: null}]), /did not come back/);
});

test('a batch belongs to a loss if it was due during it or still under way when it began', () => {
  const loss = {fromMs: 70000, toMs: 130000};
  const batch = (due, stored) => ({due, groups: [{stored, published: stored}]});
  assert.equal(affected(loss, batch(69000, 69900)), false);
  assert.equal(affected(loss, batch(69000, 70001)), true);
  assert.equal(affected(loss, batch(69000, null)), true);
  assert.equal(affected(loss, batch(70000, 70100)), true);
  assert.equal(affected(loss, batch(130000, 170000)), false);
  // A request can break just before the engine saw the copy end, and its next attempt can be quick.
  assert.equal(affected({...loss, askedMs: 69800}, batch(69000, 69900)), true);
  assert.equal(affected({...loss, askedMs: 69800}, batch(69850, 69900)), true);
  assert.equal(affected({...loss, askedMs: 69800}, batch(69000, 69700)), false);
  // The same for alerts, which end when the receiver confirmed them.
  assert.equal(affected(loss, {due: 69000, confirmed: 70001}), true);
  assert.equal(affected(loss, {due: 69000, confirmed: 69999}), false);
});

test('only a batch without an answer from the lost copy may be in Kafka twice', () => {
  const lost = [{service: 'intake', copy: 2, askedMs: 70000, fromMs: 70000, toMs: 130000, healthyMs: 121000}, {service: 'gateway', copy: 1, askedMs: 200000, fromMs: 200000, toMs: 260000, healthyMs: 250000}];
  const batch = (first, ...attempts) => ({customer: 'load-01', kind: 'ordinary', first, count: 500, unanswered: attempts});
  const {repeated, unexplained} = unanswered([
    batch(0), batch(500, [69800, 70100, 1]), batch(1000, [69800, 70100, 1], [72000, 75000, 1]),
    // Another copy, and a time before the loss.
    batch(1500, [71000, 72000, 0]), batch(2000, [60000, 61000, 1])], lost);
  assert.deepEqual(repeated, [['load-01', 500, 500, 1], ['load-01', 1000, 500, 2]]);
  assert.equal(unexplained, 2);
  assert.deepEqual(unanswered([batch(0)], []), {repeated: [], unexplained: 0});
});
