// The records of a run in which nothing went wrong, for each line of a list such as
// qualification.list. The tests break them one thing at a time. No I/O and no stack.
import * as collectorPlan from './collector-plan.mjs';
import {reliable} from './delivery.mjs';
import {copyFor, customerName, EVENTS_PER_ALERT, plan, settings} from './schedule.mjs';

export const START = 1_700_000_000_000;
export const PROJECT = 'p';
// How far each clock is ahead of that of the loader.
export const DATABASE = 40, RECEIVER = 15;
// When each thing happens, from the scheduled time of a batch.
const SENT = 5, ACCEPTED = 45, STORED = 400, PUBLISHED = 700, RECORDED = 760, CONFIRMED = 800, SETTLED = 810;

// The name and the settings of each line, as series.sh reads them.
export const linesOf = text => text.split(/\r?\n/).filter(line => /^[a-z0-9]/.test(line)).map(line => {
  const [, name, rest] = /^([a-z0-9-]+):(.*)$/.exec(line);
  return {name, env: Object.fromEntries([...rest.matchAll(/([A-Z_]+)=(?:"([^"]*)"|(\S+))/g)].map(([, key, quoted, word]) => [key, quoted ?? word]))};
});

const every = (step, from, to) => Array.from({length: Math.max(0, Math.ceil((to - from) / step))}, (_, i) => from + i * step);
const iso = ms => new Date(START + ms).toISOString();
const stats = (names, to) => every(5000, 0, to).flatMap(at => names.map(name => `${(START + at) / 1000}\t${name}\t10.0%\t100MiB / 384MiB\n`)).join('');

// What score.mjs takes.
export function records(env) {
  const s = settings(env), p = plan(s), copies = s.copies;
  const losses = s.losses.planned.map(({service, copy, atSeconds}) => {
    const killed = atSeconds * 1000 + 100;
    return {service, copy, askedAt: iso(killed - 100), killedAt: iso(killed), startedAt: iso(killed + 30000), healthyAt: iso(killed + 42000)};
  });
  // The balancer needs two failures to take a copy out of service, and two checks to take it back.
  const outOf = service => losses.filter(l => l.service === service).map(l => ({copy: l.copy - 1, from: Date.parse(l.killedAt) - START + 1500, to: Date.parse(l.healthyAt) - START + 1500}));
  const service = Object.fromEntries(['intake', 'gateway'].map(name => [name, outOf(name).flatMap(({copy, from, to}) => [{copy, inService: false, at: from}, {copy, inService: true, at: to}])]));
  const working = (name, wanted, at) => {
    const out = outOf(name).find(o => o.copy === wanted % copies[name] && at >= o.from - 1500 && at < o.to);
    return (wanted + (out ? 1 : 0)) % copies[name];
  };

  const batches = [], stored = [], alerts = [], receipts = [{violations: {}, forgotten: 0}], timeline = new Map();
  for (let c = 0; c < s.customers; c++) {
    const customer = customerName(c + 1), kind = s.delivery?.receivers[customer] ?? 'healthy';
    const own = {stored: [], published: [], recorded: [], confirmed: []};
    timeline.set(customer, own);
    let n = 0;
    for (const {kind: what, first, count, due} of p.sends(c)) {
      const wanted = copyFor(c, n++, copies.intake), copy = working('intake', wanted, due + SENT);
      const only = Array.from({length: copies.intake}, (_, i) => i === copy ? 1 : 0);
      batches.push({customer, kind: what, first, count, due, phase: p.phase(due), attempted: due + SENT, accepted: due + ACCEPTED, attempts: 1, refusals: {}, ownDelay: 1,
        wanted, copy, tried: only, answered: [...only], unanswered: [], acceptedBy: copy});
      if (what === 'replay') continue;
      stored.push([customer, first, START + DATABASE + due + STORED, START + DATABASE + due + PUBLISHED, count]);
      own.stored.push([due + STORED, count]);
      own.published.push([due + PUBLISHED, count]);
      if (!s.delivery) continue;
      const events = what === 'private' ? ['private-' + customer] : every(EVENTS_PER_ALERT, Math.ceil(first / EVENTS_PER_ALERT) * EVENTS_PER_ALERT, first + count).map(e => 'evt-' + e);
      for (const event of events) {
        const id = customer + '#' + event, slow = kind === 'slow' ? s.delivery.slowMs : 0;
        const confirmed = ['healthy', 'slow', 'partial'].includes(kind) ? due + CONFIRMED + slow : null;
        const state = kind === 'unapproved' ? 'FAILED' : confirmed === null ? 'PENDING' : kind === 'partial' ? 'PARTIAL' : 'SENT';
        alerts.push(['alert', customer, event, id, state, 1, START + DATABASE + due + RECORDED, confirmed === null ? null : START + DATABASE + due + SETTLED + slow]);
        own.recorded.push(due + RECORDED);
        if (kind === 'unapproved') continue;
        if (confirmed !== null) own.confirmed.push(confirmed);
        const arrived = START + RECEIVER + due + CONFIRMED - 10;
        receipts.push([customer, id, arrived, arrived, 1, confirmed === null ? null : START + RECEIVER + confirmed, confirmed === null ? 0 : 1]);
      }
    }
  }
  // After the longest time that a queue may take, so that a test can let one of them take longer.
  const readAt = p.endMs + 1000 * s.drainSeconds + 10000;
  if (s.delivery) alerts.unshift(['taken', START + DATABASE + readAt]);

  // What the database held every two seconds.
  const seen = Object.fromEntries([...timeline.keys()].map(customer => [customer, {stored: 0, published: 0, recorded: 0, confirmed: 0, events: 0, sent: 0}]));
  const samples = every(2000, 1000, p.endMs + 5000).map(at => ({at: START + DATABASE + at, customers: Object.fromEntries([...timeline].map(([customer, own]) => {
    const now = seen[customer];
    while (own.stored[now.stored]?.[0] <= at) now.events += own.stored[now.stored++][1];
    while (own.published[now.published]?.[0] <= at) now.sent += own.published[now.published++][1];
    while (own.recorded[now.recorded] <= at) now.recorded++;
    while (own.confirmed[now.confirmed] <= at) now.confirmed++;
    const age = (list, i, waits) => waits ? at - (list[i]?.[0] ?? list[i]) : 0;
    return [customer, [now.events, now.events - now.sent, age(own.stored, now.published, now.events > now.sent), 0,
      now.recorded - now.confirmed, age(own.recorded, now.confirmed, now.recorded > now.confirmed)]];
  }))}));

  // Every two seconds the next customer, and each request at the next copy of the gateway.
  const roster = [...timeline.keys()], lookupsByGateway = Array(copies.gateway).fill(0);
  const byCustomer = Map.groupBy(batches.filter(b => b.kind === 'ordinary'), b => b.customer), lookups = [];
  let request = 0;
  every(2000, 1000, p.endMs - 5000).forEach((at, i) => {
    const {customer, first, due} = byCustomer.get(roster[i % roster.length]).find(b => b.due >= at) ?? {};
    if (!customer) return;
    const ask = (from, kind) => {
      const copy = working('gateway', request++, from);
      lookupsByGateway[copy]++;
      return [from, from + 10, kind, copy];
    };
    const [missing, found] = [ask(due + STORED - 50, 404), ask(due + STORED + 100, 200)];
    lookups.push({customer, first, started: missing[0], lastMissing: missing[0], found: found[1], ended: found[1], errors: {}, asked: [missing, found]});
  });

  const names = [['postgres', 1], ['ingestion-service', copies.intake], ['enrichment-service', copies.enrichment], ['alerting-service', copies.alerting], ['api-gateway-service', copies.gateway]]
    .flatMap(([name, n]) => Array.from({length: n}, (_, i) => `${PROJECT}-${name}-${i + 1}`));
  const clock = {at: START, offsetMs: DATABASE, uncertaintyMs: 1};
  const disk = n => ({name: 'vda', reads: n, readBytes: n, readMs: n, writes: n, writtenBytes: n, writeMs: n, busyMs: n, flushes: n, flushMs: n, pressureMs: n});
  return {
    settings: s, project: PROJECT, stored, aside: [], samples, losses, lookups, analyzed: [], held: null,
    run: {startedAtMs: START, endMs: p.endMs, batches, lookupsByGateway, service},
    clocks: {before: {...clock}, after: {...clock, at: START + readAt}},
    machine: {cpus: 8, disk: {name: 'vda', device: '8:0'}, samples: every(2000, 0, p.endMs + 5000).map((at, i) => ({at, busy: 50, stolen: 0.1, disk: disk(i)}))},
    stats: stats([...names, 'something-else'], p.endMs + 5000),
    ...s.delivery && {alerts, receipts, clockSamples: every(1000, -1000, readAt + 3000).map(at => ({at: START + RECEIVER + at, offsetMs: DATABASE - RECEIVER, uncertaintyMs: 0.5}))},
    reader: s.reader && {fromMs: s.reader.atSeconds * 1000 + 200, toMs: (s.reader.atSeconds + s.reader.seconds) * 1000 - 3000, requests: 800, retries: 0,
      byGateway: Array(copies.gateway).fill(800 / copies.gateway)},
    auditors: s.auditors && {exports: 300, exportedEvents: 6000000, longestExport: {ms: 60000, events: 350000, megabytes: 120}, abandoned: 116, cutAtEnd: 4,
      answered: {search: 838, statistics: 838, summary: 838, list: 1676, preview: 690, export: 420},
      refused: {search: 0, statistics: 2, summary: 1, list: 0, preview: 121, export: 88}, stillRefused: {search: 0, statistics: 0, summary: 0, list: 0, preview: 20, export: 15},
      p95Ms: {search: 19, statistics: 53, summary: 34, list: 22, preview: 290, export: 45000}, slowestMs: {search: 127, statistics: 666, summary: 347, list: 248, preview: 588, export: 60000},
      copies: Array(copies.gateway).fill(2650), broken: {}, unexplained: 0, endedByClient: {}, waitedInVain: 0}
  };
}

// What collector-score.mjs takes. The collector reads up to 20 pages in each cycle, a tenth of a second for each,
// and nothing while it is stopped. The refused rows follow the load.
export function collectorRecords(env) {
  const s = collectorPlan.settings(env), p = collectorPlan.plan(s);
  const micros = at => (START + at) * 1000;
  const rows = Array.from({length: p.rows}, (_, n) => [micros(p.due(n)) + 500, 'r_' + n, 'other']);
  const [from, to] = [p.of('stopped').from, p.of('stopped').to];
  const stop = s.stopSeconds ? {askedAt: START + from + 50, stoppedAt: START + from + 500, resumedAt: START + to + 50} : null;
  const requests = [], stored = [], samples = [], quarantined = [];
  let position = s.historyRows, through = 0, lastSample = -1000;
  const time = row => row[0] / 1000 - START;
  const sample = at => {
    if (at <= lastSample) return;
    lastSample = at;
    samples.push({at: START + at, monotonic: 5000 + at, position, since: START + through, busy: 50, stolen: 0.1});
  };
  const rest = (a, b) => every(1000, a, b).forEach(sample);
  const issue = at => { for (let i = 0; i < s.refusedRows; i++) rows.push([micros(at) - 40_000_000_000_000, 'x_' + i, 'other']); };
  let refused = false;
  for (let t = 1000, end = p.endMs + 3 * s.pollMs; t < end;) {
    if (stop && t >= from && t < to) { rest(t, to); t = to + 2500; }
    if (!refused && t >= p.endMs + s.pollMs) { issue(t - 100); refused = true; }
    let at = t;
    for (let page = 0; page < collectorPlan.PAGES_PER_POLL; page++) {
      const answer = (kind, after, more) => requests.push({kind, arrived: START + at + after, answered: START + at + after + 5, status: 200, ...more});
      answer('verify', 0, {status: 204});
      const read = [];
      const next = () => rows[position - s.historyRows + read.length];
      while (next() && read.length < s.pageRows && (next()[1].startsWith('x_') || time(next()) < at)) read.push(next());
      const markers = read.map(row => row[1]), [accepted, kept] = [markers.filter(m => m.startsWith('r_')), markers.filter(m => m.startsWith('x_'))];
      if (read.length) answer('batch', 30, {accepted, refused: kept, other: 0});
      quarantined.push(...kept);
      for (const row of read.filter(r => r[1].startsWith('r_'))) stored.push(['id-' + row[1], row[1], row[0], START + at + 300, START + at + 400]);
      position += read.length;
      const behind = read.length === s.pageRows;
      if (!behind) { answer('claim', 50, {to: START + at, through: START + at, reason: null}); through = at; }
      answer('verify', 60, {status: 204});
      at += 100;
      if (!behind) break;
    }
    sample(at);
    rest(at + 900, at + s.pollMs);
    t = at + s.pollMs;
  }
  // A look through the gateway every two seconds. It confirms what was claimed and stored by then.
  let e = 0, c = 0;
  const claims = requests.filter(q => q.kind === 'claim');
  const reports = every(2000, 3000, p.endMs).map(at => {
    while (stored[e]?.[3] <= START + at - 100) e++;
    while (claims[c]?.answered <= START + at - 1000) c++;
    return {asked: START + at, answered: START + at + 50, status: 'UNVERIFIED', confirmedThrough: claims[c - 1]?.through ?? null, newest: stored[e - 1]?.[0] ?? null};
  });
  return {
    settings: s, project: PROJECT, rows, requests, stored, samples, stop, quarantined, reports, issued: refused ? s.refusedRows : 0,
    load: {startedAt: START, rows: p.rows}, finalPosition: position, drained: true, sentUnexpected: 0, finalReport: 'COMPLETE',
    refusedReport: s.refusedRows ? {status: 'INCOMPLETE', reasons: ['EVENTS_REFUSED']} : null, cpus: 8,
    stats: stats(['collector-agent-1', 'postgres-1', 'demo-mysql-1'].map(name => `${PROJECT}-${name}`).concat('something-else'), p.endMs + 5000)
  };
}
