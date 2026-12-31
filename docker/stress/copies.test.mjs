import assert from 'node:assert/strict';
import test from 'node:test';
import {explained, hosts, pool, share} from './copies.mjs';

test('one copy is reached by the name of its service, several by their own names', () => {
  assert.deepEqual(hosts('ingestion-service', 1), ['ingestion-service']);
  assert.deepEqual(hosts('ingestion-service', 3, 'p'), ['p-ingestion-service-1', 'p-ingestion-service-2', 'p-ingestion-service-3']);
  // The name of a service leads to any of its copies, so the shares would not be known.
  assert.throws(() => hosts('ingestion-service', 2, ''), /PROJECT/);
});

test('requests without a schedule take the copies in turn', () => {
  const turns = share(3);
  assert.deepEqual([1, 2, 3, 4].map(() => turns.next()), [0, 1, 2, 0]);
  turns.answered(0, 200);
  turns.answered(0, 404);
  turns.answered(2, 403);
  // A copy that only refuses or fails does no work.
  for (const status of [429, 500, 503]) turns.answered(1, status);
  assert.deepEqual(turns.counts, [2, 0, 1]);
});

test('a copy leaves after two failures in a row and returns after two good checks', () => {
  let time = 0;
  const copies = pool(3, {balanced: true, clock: () => time});
  assert.deepEqual([0, 1, 2].map(copies.pick), [0, 1, 2]);
  copies.failed(1);
  // One failure can be chance, and an answer ends the count.
  copies.answered(1, 503);
  copies.failed(1);
  assert.equal(copies.pick(1), 1);
  time = 100;
  copies.checked(1, false);
  // The next copy in turn gets its share, as behind a load balancer.
  assert.deepEqual([0, 1, 2, 4].map(copies.pick), [0, 2, 2, 2]);
  assert.deepEqual([1, 2, 3].map(copies.next), [0, 2, 2]);
  assert.equal(copies.inService(), 2);
  // A late answer of a copy that is out does not bring it back. Only its health does.
  copies.answered(1, 200);
  copies.answered(1, 200);
  assert.equal(copies.pick(1), 2);
  time = 200;
  copies.checked(1, true);
  copies.checked(1, false);
  copies.checked(1, true);
  assert.equal(copies.pick(1), 2);
  copies.checked(1, true);
  assert.equal(copies.pick(1), 1);
  assert.deepEqual(copies.changes, [{copy: 1, inService: false, at: 100}, {copy: 1, inService: true, at: 200}]);
});

test('if no copy is in service, all of them are tried', () => {
  const copies = pool(2, {balanced: true});
  for (const copy of [0, 0, 1, 1]) copies.failed(copy);
  assert.deepEqual([copies.inService(), copies.pick(0), copies.pick(1)], [2, 0, 1]);
});

test('without a planned loss every copy stays in service, so a failure stays visible', () => {
  const copies = pool(2);
  for (let i = 0; i < 9; i++) copies.failed(1);
  assert.equal(copies.pick(1), 1);
  assert.deepEqual(copies.changes, []);
});

test('a broken request is explained only by a copy that leaves soon after or is away', () => {
  const changes = [{copy: 1, inService: false, at: 70000}, {copy: 1, inService: true, at: 120000}];
  assert.equal(explained(changes, {copy: 1, from: 60000, to: 66000}), true);
  assert.equal(explained(changes, {copy: 1, from: 60000, to: 80000}), true);
  assert.equal(explained(changes, {copy: 1, from: 119000, to: 121000}), true);
  assert.equal(explained(changes, {copy: 1, from: 40000, to: 50000}), false);
  assert.equal(explained(changes, {copy: 1, from: 120500, to: 121000}), false);
  assert.equal(explained(changes, {copy: 0, from: 60000, to: 80000}), false);
});
