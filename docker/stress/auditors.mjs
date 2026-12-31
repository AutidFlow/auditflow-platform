// Auditors at work during a measured run with AUDITORS=1. Some export slowly, one
// of them gives up each time, some preview rules, and the others search.
// 'tokens' runs in the loader, which has the signing key. 'run' reads its
// output in a client with an address of its own.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {balanced, explained, gateways, pool, watch} from './copies.mjs';
import {percentile} from './percentiles.mjs';

const EXPORTERS = 5, PREVIEWERS = 4;
// A slow line. The reports of the default load take several seconds to minutes with it.
const BYTES_PER_SECOND = 2 * 1048576;
const LIST_LIMIT_MS = 2000;
// One searcher makes a request in this time, so that all of them stay below the limit for one address.
const SEARCH_PAUSE_MS = 400;

if (process.argv[2] === 'tokens') {
  const {token, tenants, from, to} = await import('./fixture.mjs');
  console.log(JSON.stringify({from, to, customers: tenants.map(name => ({name, token: token(name, ['customer-analysts'])}))}));
} else {
  const {from, to, customers} = JSON.parse(readFileSync(0, 'utf8'));
  const end = Date.now() + 1000 * Number(process.argv[3]);
  const window = 'from=' + from + '&to=' + to;
  // If a copy of the gateway is lost on purpose, the auditors have a balancer too.
  const turns = pool(gateways.length, {balanced: balanced('gateway')});
  const broken = [];
  // A person whose connection breaks asks again. The end tells whether a lost copy explains it.
  function broke(kind, copy, from) {
    if (!balanced('gateway') || Date.now() > end + 30000) return false;
    turns.failed(copy);
    broken.push({kind, copy, from, to: Date.now()});
    return true;
  }
  const result = {exports: 0, exportedEvents: 0, longestExportMs: 0, abandoned: 0, previews: 0, refused: {}, answered: {}, p95Ms: {}, slowestMs: {}};
  const times = {};

  // Like the console, it asks once more after a refusal.
  async function ask({name, token}, kind, path, init = {}) {
    for (let attempt = 0; ; attempt++) {
      const copy = turns.next();
      const start = performance.now(), asked = Date.now();
      let response, text;
      try {
        response = await fetch(gateways[copy] + path, {...init, signal: AbortSignal.timeout(120000),
          headers: {Authorization: 'Bearer ' + token, 'Content-Type': 'application/json'}});
        // A report is read slowly, by the one who asked for it.
        if (kind !== 'export' || response.status !== 200) text = await response.text();
      } catch (error) {
        if (!broke(kind, copy, asked)) throw error;
        await sleep(1000);
        attempt--;
        continue;
      }
      turns.answered(copy, response.status);
      if (response.status === 429) {
        const {message} = JSON.parse(text);
        assert.match(message, /^too many large requests/, 'unexpected source of throttling');
        assert.notEqual(kind, 'list', 'an ordinary list was refused');
        result.refused[kind] = (result.refused[kind] ?? 0) + 1;
        if (attempt) return null;
        await sleep(1000 * Number(response.headers.get('retry-after')));
        continue;
      }
      assert.equal(response.status, 200, kind + ' of ' + name);
      if (kind === 'export') return {response, copy, asked};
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
      const {response, copy, asked} = given;
      let read = 0, lines = 0, head = '', tail = '', rest = '';
      const decoder = new TextDecoder();
      let gone = false;
      try {
        for await (const chunk of response.body) {
          read += chunk.length;
          const text = decoder.decode(chunk, {stream: true});
          if (head.length < 8192) head += text;
          tail = (tail + text).slice(-200);
          const complete = (rest + text).split('\n');
          rest = complete.pop();
          lines += complete.filter(line => line.includes('controls=')).length;
          gone = givesUp && read > 1048576 || Date.now() > end + 30000;
          if (gone) break; // closes the connection
          await sleep(Math.max(0, start + 1000 * read / BYTES_PER_SECOND - Date.now()));
        }
      } catch (error) {
        if (!broke('export', copy, asked)) throw error;
        await sleep(1000);
        continue;
      }
      if (gone) { result.abandoned++; await sleep(1000); continue; }
      const promised = Number(/^Events: (\d+)$/m.exec(head)[1]);
      const reached = Number(/\nEND OF REPORT, (\d+) events\n$/.exec(tail)?.[1] ?? NaN);
      assert.deepEqual([reached, lines], [promised, promised], 'the lines of a report disagree with its totals');
      assert.ok(head.includes('Customer: ' + customer.name + '\n'), 'a report of somebody else');
      result.exports++;
      result.exportedEvents += promised;
      result.longestExportMs = Math.max(result.longestExportMs, Date.now() - start);
    }
  }

  async function previewer(customer) {
    while (Date.now() < end) {
      const text = await ask(customer, 'preview', '/alert-rules/dry-run?' + window, {method: 'POST', body: '{}'});
      if (text) result.previews++;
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
  result.copies = turns.counts;
  // Requests without an answer, by kind. Only a copy that was out of service may explain them.
  result.broken = Object.fromEntries([...Map.groupBy(broken, b => b.kind)].map(([kind, all]) => [kind, all.length]));
  const unexplained = broken.filter(b => !explained(turns.changes, b));
  console.log(JSON.stringify(result));
  assert.ok(result.exports && result.abandoned && result.previews, 'expected exports and previews to go on');
  assert.ok(turns.counts.every(n => n > 0), 'a gateway answered nothing');
  assert.deepEqual(unexplained, [], 'connections broke that no lost copy explains');
  assert.ok(result.p95Ms.list <= LIST_LIMIT_MS, 'ordinary lists were slow');
}
