// Node 22, synthetic Docker stack only. 'live' tolerates arrivals in flight.
// The default 'final' mode requires both Kafka consumers to have caught up.
import { setTimeout as sleep } from 'node:timers/promises';
import { readFileSync, writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { createInterface } from 'node:readline';
import { now } from './clock.mjs';
import { gateways, share } from './copies.mjs';
import { consistent } from './delivery.mjs';
import { READER_ENDS_EARLY_MS, READER_REQUEST_MS, settings } from './schedule.mjs';

const mode = process.argv[2] ?? 'final';
// A separate pair reader has neither a signing key nor a fixture clock.
const fixture = mode === 'pairs' ? receiveShard() : await import('./fixture.mjs');
const { token, tenants, countFor, from, to, totalEvents } = fixture;
const live = mode === 'live';
const windowQuery = new URLSearchParams({ from, to });
const start = performance.now();
// A measured run gives the live reader its time in the schedule.
const scheduled = live && process.argv[3] === 'scheduled' ? settings(process.env).reader : null;
let liveUntil = start + 60_000;
const turns = share(gateways.length);
const metrics = { mode, requests: 0, retries: 0, denials: 0, eventSamples: 0, alerts: 0, csvRows: 0, csvBytes: 0, pairs: 0 };
const expected = tenant => countFor(tenant) + 1;
const exportsFor = tenant => Math.ceil(countFor(tenant) / 100) + 1;
const other = tenant => tenants[(tenants.indexOf(tenant) + 1) % tenants.length];
const privateAlerts = new Map(fixture.alerts);
const ownerFile = '/tmp/verified-owners.json';
const analyst = ['customer-analysts'];
const admin = ['customer-admins'];
const operator = ['operators'];
const adminOperator = [...admin, ...operator];
const afterDrain = ['final', 'owners', 'reports'].includes(mode);
// Without this option nothing may be delivered. With it, one customer still has no approval.
const receivers = afterDrain && settings(process.env).delivery?.receivers;
const approved = tenant => Boolean(receivers) && receivers[tenant] !== 'unapproved';
const referenceFile = tenant => '/tmp/references-' + tenant + '.json';
const references = new Map();

// The private tmpfs holds compact per-customer expectations for the final
// signed checks. Input is one JSON row per customer from references.sql.
async function saveReferences() {
  const remaining = new Set(tenants);
  for await (const line of createInterface({ input: process.stdin })) {
    const { tenant, digests, samples } = JSON.parse(line);
    check(remaining.delete(tenant), 'Unexpected customer in evidence references');
    writeFileSync(referenceFile(tenant), JSON.stringify({ digests, samples: Object.assign({}, ...samples) }),
      { mode: 0o600, flag: 'wx' });
  }
  check(!remaining.size, 'Missing customer evidence references');
}

function checkReference(tenant, id, value) {
  check(value?.evidenceKey?.startsWith('customer_id=' + tenant + '/') &&
    /^[0-9a-f]{64}$/.test(value.evidenceSha256), tenant + ' invalid evidence reference');
  if (afterDrain) {
    check(references.get(tenant).samples[id] === value.evidenceKey + '#' + value.evidenceSha256,
      tenant + ' evidence reference differs from committed event');
  }
}

function check(ok, description) {
  if (!ok) throw new Error(description);
}

function onlyTenant(tenant, text, route) {
  for (const match of text.matchAll(/load-\d+/g)) {
    check(match[0] === tenant, `${tenant} received ${match[0]} marker on ${route}`);
  }
}

function sources(roster, index, count) {
  check(Number.isInteger(count) && count > 0 && count <= roster.length &&
    Number.isInteger(index) && index >= 0 && index < count, 'Invalid reader index or count');
  return roster.filter((_, i) => i % count === index);
}

// The owners phase saves only verified alert paths in disposable tmpfs. Each
// pipe carries short-lived user tokens for exactly one subset of the callers.
function sendShard() {
  check(!process.stdout.isTTY, 'Pipe the manifest directly to a pair reader');
  const owner = JSON.parse(readFileSync(ownerFile, 'utf8'));
  check(owner.from === from && owner.to === to && owner.totalEvents === totalEvents &&
    JSON.stringify(owner.tenants) === JSON.stringify(tenants), 'Stale owner checks');
  const index = Number(process.argv[3]);
  const count = Number(process.argv[4]);
  const tokens = sources(tenants, index, count).map(t => token(t));
  process.stdout.write(JSON.stringify({ tenants, alerts: owner.alerts, index, count, tokens }));
}

function receiveShard() {
  let payload;
  try {
    payload = JSON.parse(readFileSync(0, 'utf8'));
  } catch {
    throw new Error('Missing or incomplete reader manifest');
  }
  const { tenants, alerts, index, count, tokens } = payload;
  check(Array.isArray(tenants) && tenants.every(t => /^load-\d+$/.test(t)) &&
    new Set(tenants).size === tenants.length, 'Invalid customer roster');
  const callers = sources(tenants, index, count);
  check(Array.isArray(alerts) && alerts.length === tenants.length && alerts.every(([t, path], i) =>
    t === tenants[i] && /^\/alerts\/[a-f0-9-]+$/.test(path)), 'Invalid owner alert paths');
  check(Array.isArray(tokens) && tokens.length === callers.length &&
    tokens.every(t => /^[\w-]+\.[\w-]+\.[\w-]+$/.test(t)), 'Invalid reader credentials');
  const signed = new Map(callers.map((t, i) => [t, tokens[i]]));
  return { tenants, alerts, index, count, callers, token: t => signed.get(t) };
}

// Reserve one slot per attempt across all workers, including bounded retries.
let nextRequest = 0;
async function request(tenant, path, { groups, headers = {}, post, method, status = [200], csv = false } = {}) {
  for (let attempt = 0; ; attempt++) {
    const slot = Math.max(performance.now(), nextRequest);
    nextRequest = slot + (mode === 'pairs' ? 55 : READER_REQUEST_MS);
    await sleep(slot - performance.now());
    metrics.requests++;
    const copy = turns.next();
    const response = await fetch(gateways[copy] + path, {
      redirect: 'error',
      signal: AbortSignal.timeout(csv ? Math.max(180_000, Math.ceil(expected(tenant) / 4)) : 30_000),
      method: method ?? (post ? 'POST' : 'GET'),
      headers: {
        ...(tenant && { Authorization: 'Bearer ' + token(tenant, groups) }),
        ...(post && { 'Content-Type': 'application/json' }),
        ...headers,
      },
      body: post && JSON.stringify(post),
    });
    turns.answered(copy, response.status);
    if ((response.status === 429 || response.status === 503) && attempt < 5) {
      onlyTenant(null, await response.text(), 'retry response');
      metrics.retries++;
      const seconds = Number(response.headers.get('Retry-After')) || 1;
      await sleep(Math.min(5000, Math.max(500, 1000 * seconds)));
      continue;
    }
    if (!status.includes(response.status)) {
      await response.body?.cancel();
      throw new Error(`${tenant} ${path} expected ${status}, got ${response.status}`);
    }
    if (csv) return response;
    const data = await response.json();
    const scope = response.ok && headers['X-Acting-Customer-Id'] || tenant;
    onlyTenant(scope, JSON.stringify(data), path);
    if (!response.ok) {
      if (status.length === 1) metrics.denials++;
      return null;
    }
    return data;
  }
}

function indexFor(tenant, id) {
  if (id === 'private-' + tenant) return countFor(tenant);
  const n = Number(id?.slice(4));
  check(Number.isSafeInteger(n) && n >= 0 && n < countFor(tenant) && id === 'evt-' + n,
    tenant + ' unexpected event ID');
  return n;
}

function checkEvent(tenant, row, id = row?.eventId) {
  check(row?.eventId === id && row.userId?.startsWith(tenant + '-') &&
    row.sessionId?.startsWith(tenant + '-') && row.resource?.startsWith(tenant + '-'),
    tenant + ' event identity or ownership mismatch');
  const n = indexFor(tenant, id);
  check((row.eventType === 'DATA_EXPORT') === (n % 100 === 0 || n === countFor(tenant)),
    tenant + ' unexpected export classification');
  metrics.eventSamples++;
}

function checkAlert(tenant, alert, context) {
  check(alert.ruleId === 'rule-' + tenant && alert.ruleName === tenant + '-exports' &&
    alert.event?.eventType === 'DATA_EXPORT' && alert.evidenceVerified === true,
    tenant + ' unexpected rule or unverified alert join');
  checkReference(tenant, alert.eventId, alert);
  if (afterDrain) check(consistent(alert, approved(tenant)), tenant + ' unexpected alert delivery');
  if (context) check(alert.evidenceKey === context.evidenceKey && alert.evidenceSha256 === context.evidenceSha256,
    tenant + ' alert evidence differs from event context');
  checkEvent(tenant, alert.event, alert.eventId);
}

async function eventDetail(tenant, id, options = {}) {
  const detail = await request(tenant, '/audit-logs/' + id, { status: live ? [200, 404] : [200], ...options });
  if (!detail) return;
  const scope = options.headers?.['X-Acting-Customer-Id'] ?? tenant;
  checkEvent(scope, detail.event, id);
  check(detail.context?.sourceId === 'source-' + scope, scope + ' event source');
  checkReference(scope, id, detail.context);
  for (const alert of detail.alerts) {
    check(alert.eventId === id, scope + ' unrelated alert');
    checkAlert(scope, alert, detail.context);
  }
  if (!live) check(detail.alerts.length === Number(detail.event.eventType === 'DATA_EXPORT'), scope + ' linked alert count');
  return detail;
}

const sum = values => values.reduce((a, b) => a + b, 0);
async function stats(tenant) {
  const s = await request(tenant, '/stats?' + windowQuery);
  const n = s.totals.events;
  check(live ? n >= 0 && n <= expected(tenant) : n === expected(tenant),
    `${tenant} stats count ${n}, expected ${expected(tenant)}`);
  check(sum(Object.values(s.byType)) === n && sum(Object.values(s.byRisk)) === n &&
    sum(s.perDay.map(d => d.events)) === n && sum(s.byHourOfWeek.flat()) === n,
    tenant + ' inconsistent event aggregates');
  for (const entry of [...s.topUsers, ...s.topResources]) {
    check(entry.name.startsWith(tenant + '-'), tenant + ' foreign dashboard result');
  }
  if (!live) check(s.byType.DATA_EXPORT === exportsFor(tenant) && s.totals.alerts === exportsFor(tenant),
    tenant + ' dashboard export or alert count');
}

async function pages(tenant) {
  const base = '/audit-logs?' + windowQuery + '&limit=50';
  const first = await request(tenant, base);
  const second = live || first.length < 50 ? [] : await request(tenant, base + '&olderThan=' + first.at(-1).eventId);
  const rows = [...first, ...second];
  rows.forEach(row => checkEvent(tenant, row));
  if (!live) check(first.length === Math.min(50, expected(tenant)) &&
    new Set(rows.map(row => row.eventId)).size === Math.min(100, expected(tenant)), tenant + ' missing or overlapping event page');
}

async function checkAlerts(tenant) {
  const seen = new Set();
  const limit = live ? 10 : 250;
  let cursor = '';
  let sample;
  for (;;) {
    const page = await request(tenant, '/alerts?limit=' + limit + cursor);
    check(page.length <= limit, tenant + ' oversized alert page');
    for (const alert of page) {
      checkAlert(tenant, alert);
      if (alert.eventId === 'private-' + tenant) sample = alert;
      check(!seen.has(alert.eventId), tenant + ' repeated alert event');
      seen.add(alert.eventId);
      metrics.alerts++;
    }
    check(seen.size <= exportsFor(tenant), tenant + ' too many alerts');
    if (live || page.length < limit) break;
    cursor = '&olderThan=' + encodeURIComponent(page.at(-1).alertId);
  }
  if (live) return;
  check(seen.size === exportsFor(tenant), `${tenant} has ${seen.size} alerts, expected ${exportsFor(tenant)}`);
  await verifyPrivateAlert(tenant, sample);
}

async function verifyPrivateAlert(tenant, sample) {
  check(sample?.alertId, tenant + ' missing private alert');
  const path = '/alerts/' + encodeURIComponent(sample.alertId);
  const detail = await request(tenant, path);
  checkAlert(tenant, detail.alert, detail.context);
  check(detail.alert.alertId === sample.alertId && detail.alert.eventId === 'private-' + tenant &&
    detail.alert.evidenceKey === sample.evidenceKey && detail.alert.evidenceSha256 === sample.evidenceSha256 &&
    detail.context?.sourceId === 'source-' + tenant &&
    detail.context?.evidenceKey?.startsWith('customer_id=' + tenant + '/'),
    tenant + ' alert detail mismatch');
  privateAlerts.set(tenant, path);
}

async function rules(tenant) {
  const path = '/alert-rules';
  const own = 'rule-' + tenant;
  const list = await request(tenant, path);
  check(list.length === 1 && list[0].ruleId === own && list[0].customerId === tenant &&
    list[0].name === tenant + '-exports' && list[0].eventType === 'DATA_EXPORT', tenant + ' unexpected rule list');
  if (live) return;
  const rule = await request(tenant, path + '/' + own);
  check(rule.customerId === tenant && rule.ruleId === own && rule.enabled, tenant + ' rule ownership');
  await request(tenant, path + '/rule-' + other(tenant), { status: [404] });
  const post = { eventType: 'DATA_EXPORT', conditionExpression: "sourceId == 'source-" + tenant + "'" };
  const preview = await request(tenant, path + '/dry-run?' + windowQuery, { groups: analyst, post });
  check(preview.complete && preview.scanned === expected(tenant) &&
    preview.matched === exportsFor(tenant) && preview.sample.length > 0, tenant + ' rule preview counts');
  for (const row of preview.sample) {
    checkEvent(tenant, row);
    check(row.eventType === 'DATA_EXPORT', tenant + ' unexpected preview event');
  }
  // The fixture has one disposable rule per tenant. Confirm refused changes leave it intact.
  const foreign = path + '/rule-' + other(tenant);
  const edit = { name: 'must-never-appear', eventType: 'API_CALL' };
  await request(tenant, path + '/validate', { post, status: [403] });
  await request(tenant, path + '/' + own, { groups: analyst, method: 'PUT', post: edit, status: [403] });
  // An admin can write rules. A foreign ID must still be invisible to that admin.
  await request(tenant, foreign, { groups: admin, method: 'PUT', post: edit, status: [404] });
  await request(tenant, foreign, { groups: admin, method: 'DELETE', status: [404] });
  const headers = { 'X-Acting-Customer-Id': other(tenant), 'X-Acting-Reason': 'isolation-check' };
  for (const groups of [admin, adminOperator]) {
    await request(tenant, path + '/validate', { groups, headers, post, status: [403] });
    await request(tenant, foreign, { groups, headers, method: 'PUT', post: edit, status: [403] });
    await request(tenant, foreign, { groups, headers, method: 'DELETE', status: [403] });
    await request(tenant, '/reports/soc2?format=csv', { groups, headers, status: [403] });
  }
}

async function access(tenant) {
  const caller = other(tenant);
  const reason = tenant + '-isolation-' + Date.now();
  const acting = { 'X-Acting-Customer-Id': tenant };
  const headers = { ...acting, 'X-Acting-Reason': reason };
  const route = 'audit-logs/private-' + tenant;
  await request(caller, '/' + route, { headers, status: [403] });
  await request(caller, '/' + route, { groups: operator, headers: acting, status: [400] });
  await eventDetail(caller, 'private-' + tenant, { groups: operator, headers });
  const log = await request(tenant, '/access-log?limit=20');
  check(log.some(e => e.action === 'VIEWED' && e.target === route && e.operator &&
    e.actor === 'AuditFlow operator' && e.reason === reason), tenant + ' operator access record missing');
  const own = await request(caller, '/access-log?limit=20');
  check(!own.some(e => e.reason === reason), caller + ' unexpected operator log');
}

async function sample(tenant) {
  await pages(tenant);
  const shared = await eventDetail(tenant, 'evt-0');
  await request(tenant, '/audit-logs/private-' + other(tenant), { status: [404] });
  await checkAlerts(tenant);
  await stats(tenant);
  await rules(tenant);
  if (live) return;
  // Every customer has evt-0. Even an identical event ID must not grant
  // access to a different customer's alert for that event.
  const alert = shared.alerts[0];
  const path = '/alerts/' + encodeURIComponent(alert.alertId);
  const detail = await request(tenant, path);
  check(detail.alert?.alertId === alert.alertId && detail.alert.eventId === 'evt-0' &&
    detail.context?.sourceId === 'source-' + tenant, tenant + ' shared ID alert detail');
  checkAlert(tenant, detail.alert, detail.context);
  await request(other(tenant), path, { status: [404] });
  await eventDetail(tenant, 'private-' + tenant);
  await eventDetail(tenant, 'evt-' + (countFor(tenant) - 1));
  await access(tenant);
}

// Cover every ordered pair. A missing sentinel alone is not proof of
// isolation, so sample() has already verified each owner's positive read.
async function pairs(tenant) {
  for (const foreign of tenants) {
    if (foreign === tenant) continue;
    await request(tenant, '/audit-logs/private-' + foreign, { status: [404] });
    await request(tenant, privateAlerts.get(foreign), { status: [404] });
    await request(tenant, '/alert-rules/rule-' + foreign, { status: [404] });
    const page = await request(tenant, '/audit-logs?olderThan=private-' + foreign);
    check(Array.isArray(page) && !page.length, tenant + ' accepted another customer’s paging cursor');
    metrics.pairs++;
  }
}

// SOC2 covers all fixture event types. The fixture uses single-line fields without commas or quotes.
// Reject a changed dialect explicitly instead of silently skipping rows. One byte per expected ID.
async function report(tenant) {
  const n = expected(tenant);
  const summary = await request(tenant, '/reports/soc2/summary?' + windowQuery);
  check(summary.framework === 'SOC2' && summary.events === n &&
    sum(Object.values(summary.byType)) === n && sum(Object.values(summary.byRisk)) === n &&
    summary.byType.DATA_EXPORT === exportsFor(tenant), tenant + ' report summary');
  const download = '/reports/soc2?format=csv&' + windowQuery;
  await request(tenant, download, { status: [403] });
  const csv = await request(tenant, download, { groups: analyst, csv: true });
  check(csv.headers.get('content-type')?.startsWith('text/csv') &&
    csv.headers.get('content-disposition')?.includes('soc2-' + tenant + '-'), tenant + ' report headers');
  const seen = new Uint8Array(n);
  const { digests } = references.get(tenant);
  let batch, instant, verified = 0;
  function finishBatch() {
    if (batch) check(batch.digest('hex') === digests[verified++], tenant + ' CSV evidence mismatch');
  }
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let pending = '';
  let rows = 0;
  let header = true;
  let coverage = false;
  function consume(line) {
    if (header) {
      check(line === 'record,occurred_at,event_id,type,action,user_id,resource,ip_address,risk,anomalous,controls,evidence_key,'
        + 'evidence_sha256,source_id,coverage_status,confirmed_through,gap_count,gaps,set_aside,set_aside_undated,pending,lost,'
        + 'conflicts,conflicts_undated,expired_before,interruptions', tenant + ' unexpected CSV header');
      header = false;
      return;
    }
    onlyTenant(tenant, line, 'SOC2 CSV');
    if (!coverage) {
      // API sources cannot prove continuity. Everything accepted is stored by now, once.
      coverage = true;
      check(line === 'coverage' + ','.repeat(14) + 'UNVERIFIED,,0,,0,0,0,0,0,0,,', tenant + ' unexpected coverage in CSV');
      return;
    }
    check(line.startsWith('event,') && line.endsWith(',UNVERIFIED' + ','.repeat(11)), tenant + ' CSV line without its coverage');
    const cells = line.split(',').slice(1);
    check(cells.length === 25 && !line.includes('"') && cells[4].startsWith(tenant + '-') &&
      cells[5].startsWith(tenant + '-') && cells[10].startsWith('customer_id=' + tenant + '/') &&
      /^[0-9a-f]{64}$/.test(cells[11]) && cells[12] === 'source-' + tenant,
      tenant + ' unexpected CSV data, source or evidence pointer');
    const index = indexFor(tenant, cells[1]);
    check(!seen[index], tenant + ' duplicate CSV event');
    check((cells[2] === 'DATA_EXPORT') === (index % 100 === 0 || index === n - 1), tenant + ' CSV type');
    if (instant !== cells[0]) {
      finishBatch();
      batch = createHash('sha256');
      instant = cells[0];
    }
    batch.update(cells[1] + '\t' + cells[10] + '\t' + cells[11] + '\n');
    seen[index] = 1;
    rows++;
  }
  for await (const chunk of csv.body) {
    metrics.csvBytes += chunk.byteLength;
    const lines = (pending + decoder.decode(chunk, { stream: true })).split('\r\n');
    pending = lines.pop();
    check(pending.length <= 16384, tenant + ' malformed CSV line');
    for (const line of lines) consume(line);
  }
  finishBatch();
  check(verified === digests.length, tenant + ' incomplete CSV evidence checks');
  check(!header && coverage && pending + decoder.decode() === '' && rows === n && !seen.includes(0),
    `${tenant} incomplete CSV, read ${rows} rows of ${n}`);
  metrics.csvRows += rows;
  const log = await request(tenant, '/access-log?limit=20');
  check(log.some(e => e.action === 'REPORT_DOWNLOADED' && e.target === 'SOC2' && !e.operator),
    tenant + ' report access record missing');
  console.log(`${tenant} SOC2 checked ${rows} rows`);
}

async function parallel(limit, action, repeat = false, callers = tenants) {
  let i = 0;
  async function worker() {
    while (repeat ? performance.now() < liveUntil : i < callers.length) {
      const tenant = callers[i++ % callers.length];
      await action(tenant);
    }
  }
  await Promise.all(Array.from({ length: limit }, worker));
}

async function checkPairs(callers) {
  await parallel(4, pairs, false, callers);
  check(metrics.pairs === callers.length * (tenants.length - 1), 'Incomplete directed pair coverage');
  console.log(`Checked ${metrics.pairs} directed customer pairs.`);
}

async function reports() {
  await parallel(2, report);
  check(metrics.csvRows === totalEvents, 'Incomplete fixture coverage in CSV');
}

// Verify that each target already exists before running foreign reads during
// intake. Listing complete histories while they are growing would race arrivals.
async function sentinelOwner(tenant) {
  const detail = await eventDetail(tenant, 'private-' + tenant);
  await verifyPrivateAlert(tenant, detail.alerts[0]);
  const rule = await request(tenant, '/alert-rules/rule-' + tenant);
  check(rule.customerId === tenant && rule.ruleId === 'rule-' + tenant, tenant + ' private rule ownership');
}

function saveOwners() {
  const alerts = tenants.map(t => [t, privateAlerts.get(t)]);
  writeFileSync(ownerFile, JSON.stringify({ from, to, totalEvents, tenants, alerts }), { mode: 0o600 });
}

// Wait for the load and for the beginning of the phase. The last sample
// begins early enough to end with the phase. Returns the beginning of the load.
async function awaitPhase({ atSeconds, seconds }) {
  let load;
  while (!load) {
    try {
      load = JSON.parse(readFileSync('/tmp/started.json', 'utf8')).startedAtMs;
    } catch {
      await sleep(100);
    }
  }
  const begin = load + 1000 * atSeconds;
  await sleep(Math.max(0, Math.ceil(begin - now())));
  liveUntil = performance.now() + begin + 1000 * seconds - READER_ENDS_EARLY_MS - now();
  return load;
}

async function run() {
  if (mode === 'references') return saveReferences();
  if (afterDrain) {
    for (const tenant of tenants) references.set(tenant, JSON.parse(readFileSync(referenceFile(tenant), 'utf8')));
  }
  if (mode === 'manifest') return sendShard();
  if (mode === 'pairs') {
    metrics.index = fixture.index;
    metrics.shards = fixture.count;
    await checkPairs(fixture.callers);
    check(metrics.denials === 3 * metrics.pairs && metrics.requests === 4 * metrics.pairs + metrics.retries,
      'Incomplete foreign event, alert, rule or cursor checks');
    return;
  }
  if (mode === 'reports') return reports();
  if (mode === 'sentinels') {
    await parallel(4, sentinelOwner);
    return saveOwners();
  }
  check(live || mode === 'final' || mode === 'owners', 'Unknown read mode');
  await request(null, '/me', { status: [401] });
  await request(tenants[0], '/operator/customers', { status: [403] });
  await parallel(4, async tenant => {
    const headers = { 'X-Customer-Id': other(tenant), 'X-Roles': 'admin,operator' };
    const me = await request(tenant, '/me', { headers });
    check(me.customerId === tenant && !me.actingAs && Array.isArray(me.roles) &&
      me.roles.length === 2 && me.roles.includes('USER') && me.roles.includes('AUDITOR') &&
      Array.isArray(me.permissions) && !me.permissions.length, tenant + ' signed auditor scope');
  });
  await parallel(4, sample, live);
  check(metrics.eventSamples > 0, 'No events observed during the read check');
  if (live) return;
  check(metrics.alerts === sum(tenants.map(exportsFor)), 'Incomplete fixture coverage in alerts');
  console.log(`Validated ${tenants.length} tenants and ${metrics.alerts} alerts.`);
  if (mode === 'owners') return saveOwners();
  await Promise.all([reports(), checkPairs(tenants)]);
}

try {
  const load = scheduled && await awaitPhase(scheduled);
  const began = now();
  await run();
  if (scheduled) writeFileSync('/tmp/reader.json', JSON.stringify({ fromMs: began - load, toMs: now() - load,
    requests: metrics.requests, retries: metrics.retries, byGateway: turns.counts }), { mode: 0o600 });
  if (mode !== 'manifest') console.log(JSON.stringify({ ...metrics, seconds: Math.round((performance.now() - start) / 1000) }));
} catch (error) {
  // Keep bearer tokens and response payloads out of the run log.
  console.error('Isolation check failed:', error.message, error.cause?.code ?? '');
  process.exit(1);
}
