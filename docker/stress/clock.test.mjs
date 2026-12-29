import assert from 'node:assert/strict';
import test from 'node:test';
import {offset} from './clock.mjs';

test('the quickest answer sets the offset and its uncertainty', () => {
  assert.deepEqual(offset([
    {sent: 0, received: 400, database: 1390}, {sent: 1000, received: 1010, database: 2005}, {sent: 2000, received: 2100, database: 3090}
  ]), {at: 1005, offsetMs: 1000, uncertaintyMs: 5});
});
