import assert from 'node:assert/strict';
import test from 'node:test';
import {checkLookups, visibility} from './lookups.mjs';

// Two customers with one batch every second. Each commit is at 1000 ms, 2000 ms and so on,
// and the platform published each batch 80 ms later. A test adds the pause of PostgreSQL.
const batch = (customer, first, stored, published) => ({customer, first, groups: [{stored, published, count: 100}]});
const joined = () => ['load-01', 'load-02'].flatMap((customer, c) =>
  [1000, 2000, 3000].map((at, i) => batch(customer, i * 100, at + 10 * c, at + 10 * c + 80)));
const lookup = (lastMissing, found, extra = {}) =>
  ({customer: 'load-01', first: 100, started: 1500, lastMissing, found, ended: found ?? lastMissing, errors: {}, ...extra});
const check = (l, change = () => {}, clockErrorMs = 2) => {
  const batches = joined();
  change(batches);
  return checkLookups([l], batches, clockErrorMs);
};
const kind = r => ['confirmed', 'contradicted', 'tooSlow', 'late', 'unseen'].filter(k => r[k]).join();

test('an event that is found right after its commit confirms the commit time', () => {
  const r = check(lookup(1980, 2030));
  assert.equal(kind(r), 'confirmed');
  assert.deepEqual([r.maxMsAfterCommit, r.hidden, r.contradictions], [30, {lookups: 0, maxMs: null}, []]);
});

// The commit is noted at 2000 ms, and PostgreSQL shows it only after its pause.
const pause = (length, last = 4000) => batches => {
  batches.length = 0;
  for (const customer of ['load-01', 'load-02']) {
    batches.push(batch(customer, 0, 1000, 1080), batch(customer, 100, 2000, 2000 + length + 40), batch(customer, 200, 2000 + length + 60, last + length));
  }
};

test('an event that PostgreSQL shows late does not contradict its commit time', () => {
  // The case of a saved run: missing 567 ms after the commit, published after 801, next commit after 828.
  const r = check(lookup(2567, 3081), pause(761));
  assert.equal(kind(r), 'confirmed');
  assert.deepEqual(r.hidden, {lookups: 1, maxMs: 567});
});

test('an event that is missing after PostgreSQL had finished its commit is found', () => {
  // Published at 2080 ms, so it could be read by then.
  const r = check(lookup(2150, 2400));
  assert.equal(kind(r), 'contradicted');
  assert.deepEqual(r.contradictions, [{customer: 'load-01', first: 100, reason: 'missing after PostgreSQL had finished the commit',
    commitMs: 2000, finishedByMs: 2080, lastMissingMs: 2150, foundMs: 2400}]);
});

test('a later commit that is finished proves the earlier ones', () => {
  const unpublished = batches => { for (const b of batches) b.groups[0].published = null; };
  // load-02 committed at 2010 ms and again at 3010. The second one began after the first was finished.
  assert.equal(kind(check(lookup(2900, 3100), unpublished)), 'confirmed');
  assert.equal(kind(check({...lookup(3100, 3200), customer: 'load-02'}, unpublished)), 'contradicted');
  // A later batch of another customer that was already published proves it sooner.
  const other = batches => { unpublished(batches); batches.find(b => b.customer === 'load-02' && b.first === 100).groups[0].published = 2300; };
  assert.equal(kind(check(lookup(2250, 2400), other)), 'confirmed');
  assert.equal(kind(check(lookup(2400, 2500), other)), 'contradicted');
});

test('events of one transaction do not prove each other', () => {
  const together = batches => {
    for (const b of batches) b.groups[0].published = null;
    batches.splice(0, batches.length, ...batches.filter(b => b.first < 200));
    for (const b of batches) b.groups[0].stored = 2000;
  };
  assert.equal(kind(check(lookup(2600, 2800), together)), 'confirmed');
});

test('without any proof an event may stay hidden for five seconds and not longer', () => {
  const last = batches => { batches.length = 0; batches.push(batch('load-01', 100, 2000, null)); };
  assert.equal(kind(check(lookup(6900, 7000), last)), 'confirmed');
  const r = check(lookup(7100, 7200), last);
  assert.equal(kind(r), 'contradicted');
  assert.deepEqual([r.contradictions[0].reason, r.contradictions[0].finishedByMs], ['missing for more than 5000 ms after the commit', null]);
  // A proof that comes later than that does not extend it.
  assert.equal(kind(check(lookup(7100, 7200), batches => { last(batches); batches[0].groups[0].published = 20000; })), 'contradicted');
});

test('an event that is visible before its commit is found', () => {
  // Nothing hides an event that is not committed yet, so only the clocks have some room.
  const r = check(lookup(1850, 1960));
  assert.equal(kind(r), 'contradicted');
  assert.equal(r.contradictions[0].reason, 'found before its commit');
  assert.equal(kind(check(lookup(1850, 1980))), 'confirmed');
  assert.equal(kind(check(lookup(1850, 1960), undefined, 30)), 'confirmed');
  const never = check(lookup(null, 1960), batches => { batches.find(b => b.customer === 'load-01' && b.first === 100).groups[0].stored = null; });
  assert.deepEqual([kind(never), never.contradictions[0].reason], ['contradicted', 'found without a commit']);
});

test('each event has a time before which nobody could find it and one by which it could be found', () => {
  const limits = (batches, lookups) => { const v = visibility(lookups, batches); return batches.map(b => b.groups.map(g => [v.notBefore(g), v.by(g)])); };
  // The look-up asked for the last event, so it says nothing about the first transaction of the batch.
  const parts = () => [{customer: 'load-01', first: 100, groups: [{stored: 1000, published: 9000, count: 50}, {stored: 2000, published: 3000, count: 50}]}];
  assert.deepEqual(limits(parts(), [lookup(2700, 2800)]), [[[1000, 2000], [2700, 3000]]]);
  assert.deepEqual(limits(parts(), [lookup(1500, 2100), lookup(null, 2100)]), [[[1000, 2000], [2000, 3000]]]);
  // A miss after the proof is a contradiction. It does not move the times.
  assert.deepEqual(limits(parts(), [lookup(8000, 8100)]), [[[1000, 2000], [3000, 3000]]]);
  assert.deepEqual(limits([batch('load-01', 100, 2000, null)], []), [[[2000, 7000]]]);
});

test('a pause of PostgreSQL is not a slow answer of the gateway, but a slow answer after it is', () => {
  // Found 2400 ms after the commit time, but only 300 ms after PostgreSQL had shown it.
  assert.equal(kind(check(lookup(4050, 4400), pause(2100))), 'confirmed');
  assert.equal(kind(check(lookup(4050, 6400, {errors: {500: 9}}), pause(2100))), 'tooSlow');
  assert.equal(kind(check(lookup(2050, 4400, {errors: {500: 9}}))), 'tooSlow');
});
