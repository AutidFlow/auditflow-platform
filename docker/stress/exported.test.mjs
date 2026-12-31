import assert from 'node:assert/strict';
import test from 'node:test';
import {exported} from './exported.mjs';

const line = (customer, n) => `2026-12-24T00:00:00Z  evt-${n}  API_CALL  GET  ${customer}-user-${n}  ${customer}-resource-1`
  + `  risk=LOW  controls=SOC2:CC6.1  source=source-${customer}  customer_id=${customer}/1.jsonl#ab\n`;
const report = (lines, customer = 'load-01') => `SOC 2 Evidence Report\n\nCustomer: ${customer}\nEvents: ${lines.length}\n\n`
  + `Source source-${customer} (push): COMPLETE\n\n${lines.join('')}\nCoverage: COMPLETE\nEND OF REPORT, ${lines.length} events\n`;
function read(text, size = text.length) {
  const check = exported('load-01');
  for (let at = 0; at < text.length; at += size) check.add(text.slice(at, at + size));
  return check;
}
const good = report([1, 2, 3].map(n => line('load-01', n)));
const foreign = report([line('load-01', 1), line('load-02', 2), line('load-01', 3)]);

test('a report of the customer alone is good, however it arrives', () => {
  for (const size of [1, 2, 7, 100, good.length]) assert.equal(read(good, size).end(), 3);
});

test('one line of another customer is found although header and totals agree', () => {
  assert.throws(() => read(foreign).end(), /foreign marker/);
});

test('a marker that two parts share is found, wherever it is split', () => {
  for (let size = 1; size < 60; size++) assert.throws(() => read(foreign, size).end(), /foreign marker/);
  const at = foreign.indexOf('load-02');
  for (let split = at; split <= at + 7; split++) {
    const check = exported('load-01');
    assert.throws(() => { check.add(foreign.slice(0, split)); check.add(foreign.slice(split)); check.end(); }, /foreign marker/);
  }
});

test('what was read of a report that was given up is checked to its last character', () => {
  const at = foreign.indexOf('load-02');
  assert.throws(() => read(foreign.slice(0, at + 7)).cut(), /foreign marker/);
  read(foreign.slice(0, at)).cut();
  // A name of the customer itself may be cut anywhere
  for (let end = 0; end <= good.length; end++) read(good.slice(0, end)).cut();
});

test('an event that names nobody, lost lines and a missing end are found', () => {
  assert.throws(() => read(report([line('load-01', 1).replaceAll('load-01', 'x')])).end(), /without its customer/);
  assert.throws(() => read(good.replace(line('load-01', 2), '')).end(), /disagree/);
  assert.throws(() => read(good.replace(/\nEND[^]*/, '\n')).end(), /disagree/);
  assert.throws(() => read(report([line('load-01', 1)], 'load-02')).end(), /foreign marker/);
});
