import assert from 'node:assert/strict';
import test from 'node:test';
import {isRefusal, refusalKind} from './refusal.mjs';

test('only a busy platform may refuse a valid batch', () => {
  assert.deepEqual([400, 401, 403, 429, 500, 502, 503].filter(isRefusal), [429, 503]);
});

test('refusals are counted by their reason, or else by their status', () => {
  assert.equal(refusalKind(429, '{"message":"too many events, try later"}'), '429-event-capacity');
  assert.equal(refusalKind(503, 'not json'), '503');
});
