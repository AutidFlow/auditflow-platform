import assert from 'node:assert/strict';
import test from 'node:test';
import {heldProblem} from './held.mjs';

const held = (plannedSeconds, heldSeconds, ended = 'cut by the gateway') => heldProblem({plannedSeconds, heldSeconds, ended});

test('a report counts as held if it lasted as planned or until the limit of the gateway', () => {
  assert.equal(held(655, 603), null);
  assert.equal(held(565, 565, 'given up'), null);
  // The clocks of a download and of the gateway do not start together.
  assert.equal(held(655, 591), null);
});

test('a report that broke off early was not held', () => {
  assert.equal(held(655, 209), 'The report was held for 209 s instead of 600 s');
  assert.equal(held(300, 209), 'The report was held for 209 s instead of 300 s');
  assert.equal(held(655, 600, 'complete'), 'The report was too short to be held');
  // It lasted long enough, but nothing of it arrived any more.
  assert.equal(held(300, 300, 'ended by the client'), 'The report stood still until its client ended it');
});
