// Auditors at work during a measured run with AUDITORS=1. Some export slowly, one
// of them gives up each time, some preview rules, and the others search.
// 'tokens' runs in the loader, which has the signing key. 'run' and 'hold' read its
// output in a client with an address of its own.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {KINDS, LIST_LIMIT_MS, REPORT_BYTES_PER_SECOND} from './auditing.mjs';
import {balanced, explained, gateways, pool, watch} from './copies.mjs';
import {exported} from './exported.mjs';
import {heldProblem} from './held.mjs';
import {EndedByClient, patience} from './patience.mjs';
import {percentile} from './percentiles.mjs';

const EXPORTERS = 5, PREVIEWERS = 4;
// For a report that is held as long as the gateway allows. It needs about 100 MB for ten minutes. The gateway
// gives up after 20 seconds without progress, and with less speed the buffers on the way take that long to have room again.
const HELD_BYTES_PER_SECOND = 163840;
// One searcher makes a request in this time, so that all of them stay below the limit for one address.
const SEARCH_PAUSE_MS = 400;
// A report that is still under way this long after the auditors stopped is given up, so that the final checks can begin.
const LATE_MS = 30000;

if (process.argv[2] === 'tokens') {
  const {token, tenants, from, to} = await import('./fixture.mjs');
  console.log(JSON.stringify({from, to, customers: tenants.map(name => ({name, token: token(name, ['customer-analysts'])}))}));
} else if (process.argv[2] === 'hold') {
  // One report of the largest customer, read so slowly that it is still under way when its time is up.
  const {from, to, customers: [{name, token}]} = JSON.parse(readFileSync(0, 'utf8'));
  const plannedSeconds = Number(process.argv[3]);
  const start = Date.now(), end = start + 1000 * plannedSeconds;
  const patient = patience('the held report');
  const response = await fetch(gateways[0] + '/reports/soc2?format=text&from=' + from + '&to=' + to, {signal: patient.signal, headers: {Authorization: 'Bearer ' + token}});
  assert.equal(response.status, 200);
  const report = exported(name), decoder = new TextDecoder();
  let read = 0, ended = 'complete';
  try {
    for await (const chunk of response.body) {
      patient.moved();
      read += chunk.length;
      report.add(decoder.decode(chunk, {stream: true}));
      if (Date.now() > end) { ended = 'given up'; break; }
      await sleep(Math.max(0, start + 1000 * read / HELD_BYTES_PER_SECOND - Date.now()));
    }
  } catch (error) {
    if (error instanceof assert.AssertionError) throw error;
    ended = error instanceof EndedByClient ? 'ended by the client' : 'cut by the gateway';
  } finally {
    patient.done();
  }
  report.cut();
  const held = {plannedSeconds, heldSeconds: Math.round((Date.now() - start) / 1000), megabytes: Math.round(read / 1e6), ended};
  console.log(JSON.stringify(held));
  const problem = heldProblem(held);
  assert.equal(problem, null, problem);
} else {
  const {from, to, customers} = JSON.parse(readFileSync(0, 'utf8'));
  const end = Date.now() + 1000 * Number(process.argv[3]);
  const window = 'from=' + from + '&to=' + to;
  // If a copy of the gateway is lost on purpose, the auditors have a balancer too.
  const turns = pool(gateways.length, {balanced: balanced('gateway')});
  const broken = [], ended = [];
  // A person whose connection breaks asks again, and so does one who ended it after waiting in vain. The end
  // tells whether a lost copy explains it. Only the first was done by the gateway, so they are kept apart.
  function broke(kind, copy, from, error) {
    if (!balanced('gateway')) return false;
    turns.failed(copy);
    if (error instanceof EndedByClient) ended.push({kind, copy, from, to: Date.now(), reason: error.message});
    else broken.push({kind, copy, from, to: Date.now()});
    return true;
  }
  // One number for each kind of request. A refused one counts each time, and in `stillRefused` once if its repeat was refused too.
  const each = value => Object.fromEntries(Object.keys(KINDS).map(kind => [kind, value]));
  const result = {exports: 0, exportedEvents: 0, longestExport: {ms: 0, events: 0, megabytes: 0}, abandoned: 0, cutAtEnd: 0, answered: each(0), refused: each(0), stillRefused: each(0), p95Ms: each(null), slowestMs: each(null)};
  const times = {};

  // Like the console, it asks once more after a refusal.
  async function ask({name, token}, kind, path, init = {}) {
    for (let attempt = 0; ; attempt++) {
      const copy = turns.next();
      const start = performance.now(), asked = Date.now(), patient = patience(`a request of ${name} (${kind})`);
      let response, text;
      try {
        response = await fetch(gateways[copy] + path, {...init, signal: patient.signal,
          headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json'}});
        // A report is read slowly, by the one who asked for it.
        if (kind !== 'export' || response.status !== 200) text = await response.text();
      } catch (error) {
        patient.done();
        if (!broke(kind, copy, asked, error)) throw error;
        // With the end of the work nobody asks again. The record has the request all the same.
        if (Date.now() > end) return null;
        await sleep(1000);
        attempt--;
        continue;
      }
      turns.answered(copy, response.status);
      // Whoever reads the report goes on with it.
      if (text === undefined) return {response, copy, asked, patient};
      patient.done();
      if (response.status === 429) {
        const {message} = JSON.parse(text);
        assert.match(message, /^too many large requests/, 'unexpected source of throttling');
        assert.notEqual(kind, 'list', 'an ordinary list was refused');
        result.refused[kind]++;
        if (attempt) { result.stillRefused[kind]++; return null; }
        await sleep(1000 * Number(response.headers.get('retry-after')));
        continue;
      }
      assert.equal(response.status, 200, kind + ' of ' + name);
      assert.ok([...text.matchAll(/load-\d+/g)].every(m => m[0] === name), 'foreign marker in a ' + kind);
      (times[kind] ??= []).push(performance.now() - start);
      return text;
    }
  }

  async function exporter(customer, givesUp) {
    while (Date.now() < end) {
      const start = Date.now();
      const given = await ask(customer, 'export', '/reports/soc2?format=text&' + window);
      if (!given) continue;
      const {response, copy, asked, patient} = given;
      let read = 0;
      const report = exported(customer.name);
      const decoder = new TextDecoder();
      let gone = false, late = false;
      try {
        patient.moved();
        for await (const chunk of response.body) {
          patient.moved();
          read += chunk.length;
          report.add(decoder.decode(chunk, {stream: true}));
          gone = givesUp && read > 1048576;
          late = Date.now() > end + LATE_MS;
          if (gone || late) break; // closes the connection
          await sleep(Math.max(0, start + 1000 * read / REPORT_BYTES_PER_SECOND - Date.now()));
        }
      } catch (error) {
        // A lost copy explains a broken connection, but never a wrong line.
        if (error instanceof assert.AssertionError || !broke('export', copy, asked, error)) throw error;
        report.cut();
        await sleep(1000);
        continue;
      } finally {
        patient.done();
      }
      if (gone || late) { report.cut(); result[gone ? 'abandoned' : 'cutAtEnd']++; await sleep(1000); continue; }
      const events = report.end(), ms = Date.now() - start;
      result.exportedEvents += events;
      result.exports++;
      (times.export ??= []).push(Date.now() - asked);
      if (ms > result.longestExport.ms) result.longestExport = {ms, events, megabytes: Math.round(read / 1e6)};
      // Early in the load a report is tiny. Nobody asks for the next one at once, and the gateway limits an address.
      await sleep(Math.max(0, start + 1000 - Date.now()));
    }
  }

  async function previewer(customer) {
    while (Date.now() < end) {
      await ask(customer, 'preview', '/alert-rules/dry-run?' + window, {method: 'POST', body: '{}'});
      await sleep(1000);
    }
  }

  async function searcher(customer) {
    while (Date.now() < end) {
      for (const [kind, path] of [['list', '/audit-logs?' + window], ['search', '/audit-logs?q=' + customer.name + '&' + window],
        ['list', '/alerts?' + window], ['statistics', '/stats?' + window], ['summary', '/reports/soc2/summary?' + window]]) {
        await ask(customer, kind, path);
        // Fewer copies have to answer the same auditors, and each of them limits one address.
        await sleep(SEARCH_PAUSE_MS * gateways.length / turns.inService());
      }
    }
  }

  let working = true;
  const checks = balanced('gateway') ? watch(turns, gateways, () => working) : null;
  await Promise.all(customers.map((customer, i) => i < EXPORTERS ? exporter(customer, i === EXPORTERS - 1)
    : i < EXPORTERS + PREVIEWERS ? previewer(customer) : searcher(customer)));
  working = false;
  await checks;
  for (const [kind, all] of Object.entries(times)) {
    result.answered[kind] = all.length;
    result.p95Ms[kind] = Math.round(percentile(all.map(ms => [ms, 1]), 0.95));
    result.slowestMs[kind] = Math.round(Math.max(...all));
  }
  // A report that was given up was answered too, but its time says nothing.
  result.answered.export = result.exports + result.abandoned + result.cutAtEnd;
  result.copies = turns.counts;
  // Requests without a whole answer, by kind. Only a copy that was out of service may explain them.
  const byKind = list => Object.fromEntries([...Map.groupBy(list, b => b.kind)].map(([kind, all]) => [kind, all.length]));
  const [unexplained, inVain] = [broken, ended].map(list => list.filter(b => !explained(turns.changes, b)));
  Object.assign(result, {broken: byKind(broken), unexplained: unexplained.length, endedByClient: byKind(ended), waitedInVain: inVain.length});
  console.log(JSON.stringify(result));
  // The score judges the numbers of each kind, see auditing.mjs. These end the run at once.
  assert.ok(turns.counts.every(n => n > 0), 'a gateway answered nothing');
  assert.deepEqual(unexplained, [], 'connections broke that no lost copy explains');
  assert.deepEqual(inVain, [], 'the client waited in vain and ended requests itself, which no lost copy explains');
  assert.ok(result.p95Ms.list <= LIST_LIMIT_MS, 'ordinary lists were slow');
}
