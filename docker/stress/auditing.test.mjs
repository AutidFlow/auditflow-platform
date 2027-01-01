import assert from 'node:assert/strict';
import test from 'node:test';
import {checkAuditors, KINDS} from './auditing.mjs';

const each = value => Object.fromEntries(Object.keys(KINDS).map(kind => [kind, value]));
const record = change => ({exports: 60, abandoned: 40, answered: each(100), stillRefused: each(0), p95Ms: each(50), copies: [300, 300], unexplained: 0, waitedInVain: 0, ...change});
const check = change => checkAuditors(record(change), 2);
const nothing = {missed: [], unfit: []};

test('auditors who got answers of every kind were served', () => {
  assert.deepEqual(check({}), nothing);
});

test('a kind without any answer makes the run unfit', () => {
  for (const [kind, name] of Object.entries(KINDS)) {
    assert.deepEqual(check({answered: {...each(100), [kind]: 0}}), {missed: [], unfit: [`Auditors got no answer to any of their ${name}`]});
  }
});

test('most requests of a kind may not stay refused', () => {
  for (const [kind, name] of Object.entries(KINDS)) {
    const stillRefused = n => ({stillRefused: {...each(0), [kind]: n}});
    assert.deepEqual(check(stillRefused(100)), nothing, 'half of them');
    assert.deepEqual(check(stillRefused(101)), {missed: [`Auditors: 101 of 201 ${name} were refused again after their one repeat`], unfit: []});
    // The gateway did answer, so this is a result and not a gap in the records.
    assert.deepEqual(check({...stillRefused(9), answered: {...each(100), [kind]: 0}}), {missed: [`Auditors: 9 of 9 ${name} were refused again after their one repeat`], unfit: []});
  }
});

test('only the time of ordinary lists has a limit', () => {
  assert.deepEqual(check({p95Ms: {...each(60000), list: 2000}}), nothing);
  assert.deepEqual(check({p95Ms: {...each(50), list: 2001}}), {missed: ['Auditors: 95% of the ordinary lists within 2001 ms, limit 2000 ms'], unfit: []});
});

test('reports have to be read to their end and given up, by a client that every gateway answers', () => {
  assert.deepEqual(check({exports: 0}).unfit, ['No auditor read a report to its end']);
  assert.deepEqual(check({abandoned: 0}).unfit, ['No auditor gave up a report on the way']);
  for (const copies of [[600, 0], [600]]) assert.deepEqual(check({copies}).unfit, ['A gateway answered nothing to the auditors']);
  assert.deepEqual(check({unexplained: 2}).unfit, ['2 connections of the auditors broke, and no lost copy explains it']);
  // That was not the gateway, so it has a name of its own.
  assert.deepEqual(check({waitedInVain: 2}).unfit, ['2 requests of the auditors were ended by their own client, which waited in vain, and no lost copy explains it']);
});

test('numbers that are missing are no answers', () => {
  for (const value of [null, undefined, NaN]) {
    for (const field of ['answered', 'stillRefused', 'p95Ms']) for (const kind of Object.keys(KINDS)) {
      assert.equal(check({[field]: {...each(50), [kind]: value}}).unfit.length, 1, `${field} of ${kind} is ${value}`);
    }
    for (const field of ['exports', 'abandoned', 'unexplained', 'waitedInVain']) assert.equal(check({[field]: value}).unfit.length, 1, `${field} is ${value}`);
    assert.equal(check({copies: [300, value]}).unfit.length, 1);
  }
  assert.ok(checkAuditors({}, 2).unfit.length > Object.keys(KINDS).length);
});
