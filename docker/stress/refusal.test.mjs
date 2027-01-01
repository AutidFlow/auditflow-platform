import assert from 'node:assert/strict';
import test from 'node:test';
import {isRefusal, refusalKind, refusedInARow} from './refusal.mjs';

test('only a busy platform may refuse a valid batch', () => {
  assert.deepEqual([400, 401, 403, 429, 500, 502, 503].filter(isRefusal), [429, 503]);
});

test('the refusals of one batch count without attempts that got no answer', () => {
  assert.equal(refusedInARow({}), 0);
  assert.equal(refusedInARow({'429-event-capacity': 5, '429-gateway': 1, '503': 2, connection: 4, timeout: 3, '500': 1}), 8);
});

test('refusals are counted by their reason, or else by their status', () => {
  assert.equal(refusalKind(429, '{"message":"too many events, try later"}'), '429-event-capacity');
  assert.equal(refusalKind(503, 'not json'), '503');
});
