import assert from 'node:assert/strict';
import {existsSync} from 'node:fs';
import test from 'node:test';
import {now, offset} from './clock.mjs';

test('the quickest answer sets the offset and its uncertainty', () => {
  assert.deepEqual(offset([
    {sent: 0, received: 400, database: 1390}, {sent: 1000, received: 1010, database: 2005}, {sent: 2000, received: 2100, database: 3090}
  ]), {at: 1005, offsetMs: 1000, uncertaintyMs: 5});
});

// This needs a /tmp that can be written. run.sh also runs it as a separate reader.
test('the clock of the runner starts at the time of day and moves on', {skip: !existsSync('/tmp') && 'no /tmp here'}, () => {
  const first = now();
  assert.ok(Math.abs(first - Date.now()) < 60_000);
  assert.ok(now() >= first);
});
