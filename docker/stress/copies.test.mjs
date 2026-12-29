import assert from 'node:assert/strict';
import test from 'node:test';
import {hosts, share} from './copies.mjs';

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
