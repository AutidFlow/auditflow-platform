import assert from 'node:assert/strict';
import test from 'node:test';
import {emptiedAt, parts, retries} from './judge.mjs';

const limits = {acceptMs: 2000, searchMs: 10000, scheduleMs: 2000};
const rules = change => ({loss: 'strict', qualification: false, ...change});
const batch = (customer, phase, due, change) => ({customer, phase, due, kind: 'ordinary', attempted: due, accepted: due + 100, attempts: 1,
  groups: [{stored: due + 900, published: due + 1000}], ...change});
const loss = {service: 'intake', copy: 2, fromMs: 80000, toMs: 140000};
const chosen = (part, batches) => batches.filter(part.events).map(b => b.due);

test('with the strict rule the time of a loss is judged by itself and as part of the whole', () => {
  const batches = [70000, 90000, 150000].map(due => batch('load-01', 'steady', due));
  const [all, lost, ...more] = parts({limits, rules: rules(), lost: [loss], batches, largest: 'load-01'});
  assert.deepEqual([all.name, lost.name, more], ['', ', while copy 2 of intake was lost', []]);
  assert.deepEqual(chosen(all, batches), [70000, 90000, 150000]);
  assert.deepEqual(chosen(lost, batches), [90000]);
  assert.deepEqual(lost.limits('load-01'), limits);
});

test('with the relaxed rule the time of a loss has limits of its own and the rest keeps the agreed ones', () => {
  const batches = [70000, 90000, 150000].map(due => batch('load-01', 'steady', due));
  const [rest, lost] = parts({limits, rules: rules({loss: 'relaxed'}), lost: [loss], batches, largest: 'load-01'});
  assert.deepEqual(chosen(rest, batches), [70000, 150000]);
  assert.deepEqual(rest.limits('load-01'), limits);
  assert.deepEqual(lost.limits('load-01'), {acceptMs: 2000, searchMs: 30000, scheduleMs: 30000});
});

const burst = [batch('load-01', 'steady', 0), batch('load-01', 'burst', 1000, {accepted: 9000}), batch('load-01', 'afterBurst', 3000, {accepted: 12000}),
  batch('load-01', 'afterBurst', 11000, {accepted: 12500}), batch('load-01', 'afterBurst', 13000), batch('load-02', 'afterBurst', 3000)];

test('the queue of a customer is empty when all that was due by then has been accepted', () => {
  const own = burst.filter(b => b.customer === 'load-01');
  assert.equal(emptiedAt(own, 2000), 12500);
  assert.equal(emptiedAt(own.slice(-1), 2000), 2000);
  assert.equal(emptiedAt([...own, batch('load-01', 'afterBurst', 12400, {accepted: null})], 2000), Infinity);
});

test('a qualification also judges the burst, the time after it and the first alerts', () => {
  const [, first, during, after] = parts({limits, rules: rules({qualification: true}), lost: [], batches: burst, largest: 'load-01', burstEndMs: 2000});
  assert.deepEqual([first.name, during.name, after.name], [', in the first minutes', ', in the burst', ', after the burst']);
  assert.equal(first.events, undefined);
  assert.deepEqual([first.alerts({phase: 'warmup', due: 90000}), first.alerts({phase: 'steady', due: 59000}), first.alerts({phase: 'steady', due: 60000})], [true, true, false]);
  // Only the largest customer may be behind, and only until its queue is empty.
  assert.deepEqual(during.limits('load-01'), {...limits, scheduleMs: 30000});
  assert.deepEqual(during.limits('load-02'), limits);
  assert.deepEqual(chosen(during, burst), [1000, 3000, 11000]);
  assert.deepEqual(burst.filter(after.events).map(b => [b.customer, b.due]), [['load-01', 13000], ['load-02', 3000]]);
  assert.deepEqual(after.limits('load-01'), limits);
  assert.equal(parts({limits, rules: rules(), lost: [], batches: burst, largest: 'load-01', burstEndMs: 2000}).length, 1);
});

test('repeated attempts are counted after two minutes, apart from losses', () => {
  const again = (due, attempts, change) => batch('load-01', 'steady', due, {attempts, ...change});
  const batches = [again(100000, 9), ...Array.from({length: 99}, (_, i) => again(130000 + i, 1)), again(140000, 3, {accepted: 151500}),
    // Refused during a loss. What is allowed then has not been agreed.
    again(200000, 9), batch('load-01', 'burst', 300000, {attempts: 2}), batch('load-01', 'afterBurst', 301000)];
  const r = retries(batches, [{fromMs: 190000, toMs: 250000}]);
  assert.deepEqual(r.customers['load-01'], {steady: {batches: 100, repeatedPercent: 2, slowestMs: 11500}, burst: {batches: 1, repeatedPercent: 100, slowestMs: 100}, afterBurst: {batches: 1, repeatedPercent: 0, slowestMs: 100}});
  assert.deepEqual(r.missed, ['load-01: 2% more attempts in steady load, working value 1%', 'load-01: a batch was accepted 11500 ms after its first attempt, working value 10000 ms',
    'load-01: 100% more attempts in the burst, working value 5%']);
  assert.deepEqual(retries([again(5, 9)], []), {fromMs: 120000, customers: {}, missed: []});
});

test('once the queue of the burst is empty, repeated attempts are judged as in steady load', () => {
  // 240 batches in each part, as in the qualification. The queue of the largest customer lasts ten seconds longer than the burst.
  const part = (customer, phase, from, step, again) => Array.from({length: 240}, (_, i) =>
    batch(customer, phase, from + i * step, {attempts: i >= 240 - again ? 2 : 1, ...customer === 'load-01' && phase === 'afterBurst' && i < 40 && {accepted: 220000}}));
  const run = (customer, during, after) => retries(['load-01', 'load-02'].flatMap(c => [...part(c, 'steady', 120000, 250, 0),
    ...part(c, 'burst', 180000, 125, c === customer ? during : 0), ...part(c, 'afterBurst', 210000, 250, c === customer ? after : 0)]), [], {largest: 'load-01', burstEndMs: 210000});
  for (const customer of ['load-01', 'load-02']) {
    // 24 batches would be 5% of the burst and the time after it together.
    assert.deepEqual(run(customer, 0, 24).missed, [`${customer}: ${customer === 'load-01' ? 12.06 : 10}% more attempts in steady load after the burst, working value 1%`]);
    assert.deepEqual(run(customer, 12, 0).missed, []);
  }
  const {customers} = run('load-01', 0, 0);
  // The batch that is due as the queue becomes empty still waits behind it.
  assert.deepEqual([customers['load-01'].burst.batches, customers['load-01'].afterBurst.batches, customers['load-02'].burst.batches], [281, 199, 240]);
  // 1.004% is more than 1%, also if it is shown as 1%.
  const many = Array.from({length: 996}, (_, i) => batch('load-01', 'steady', 130000 + i, {attempts: i < 10 ? 2 : 1}));
  assert.deepEqual(retries(many, []).missed, ['load-01: 1% more attempts in steady load, working value 1%']);
});
