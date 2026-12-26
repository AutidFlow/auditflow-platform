// Only the fixture loader has the test signing key and source credentials.
import {token, ingestionToken, tenants} from './fixture.mjs';
import {hash} from 'node:crypto';
import {readFileSync, writeFileSync} from 'node:fs';
import {readEvidence, reconcile} from './reconcile.mjs';

const customers = tenants.slice(0, 3);
const gateway = 'http://api-gateway-service:8080/api/v1';
const intake = 'http://ingestion-service:8081/api/v1/events';
const excluded = /excluded-49-secret|refused-49|withheld_mysql_49|af1_[0-9a-f]{64}/i;
const expected = t => 'marker-' + t.slice(-2);
const probe = 'load-02';
const refsFile = '/tmp/references.json';
const when = '/tmp/explicit-time';
const identity = row => row.customer + '/' + row.id;
const matches = (row, context) => row.key === context.evidenceKey && row.digest === context.evidenceSha256;
let requests = 0;
function check(ok, reason) {
  if (!ok) throw Error(reason);
}
function confined(tenant, value) {
  check(!excluded.test(value), 'Excluded marker');
  for (const other of customers.filter(c => c !== tenant)) {
    check(!value.includes(other) && !value.includes(expected(other))
      && !value.includes('actor-' + other.slice(-2)), 'Foreign customer marker');
  }
  if (tenant !== 'load-01') {
    check(!/approved_mysql_49|enrolled-orders|mysql-load-01/.test(value), 'Foreign collector marker');
  }
}
async function request(url, status, tenant, headers, payload) {
  const response = await fetch(url, {method: payload ? 'POST' : 'GET', headers,
    body: payload && JSON.stringify(payload), signal:AbortSignal.timeout(15000), redirect:'error'});
  const body = await response.text();
  requests++;
  check(response.status === status, 'HTTP ' + response.status + ' instead of ' + status + ' at ' + new URL(url).pathname);
  confined(tenant, body + JSON.stringify([...response.headers]));
  // The second source belongs to load-01. Its report names it and nothing it sent.
  const content = tenant === 'load-01' ? body.replace(/^Source source-probe \(api\): UNVERIFIED, .*$/m, '') : body;
  check(!/changed-54|source-probe/.test(content), 'Quarantine leaked through HTTP');
  if (status >= 400) check(!/marker-0|load-0|actor-0|shared-49|ordinary-54|enrolled-orders/.test(body), 'Denied response disclosed data');
  return body;
}

async function send(first) {
  if (first) writeFileSync(when, new Date().toISOString(), {flag:'wx'});
  await Promise.all((first ? [probe] : customers).map(async tenant => {
    const headers = {'content-type':'application/json', 'X-Audit-Token':ingestionToken(tenant)};
    const event = {customerId:tenant, eventId:'shared-49', type:'DATA_EXPORT', action:'EXPORT_CSV',
      query:"SELECT doc #>> '{path,\n`excluded-49-secret`}' FROM records",
      resource:expected(tenant), userId:'actor-' + tenant.slice(-2), occurredAt:readFileSync(when, 'utf8')};
    if (first) return request(intake, 202, tenant, headers, event);
    const refused = {...event, eventId:'refused-49'};
    await request(intake, 400, tenant, headers, {...refused, rawLog:'excluded-49-secret'});
    for (const other of customers.filter(t => t !== tenant)) {
      await request(intake + '/batch', 403, tenant, headers, [refused, {...refused, customerId:other}]);
      await request(intake + '/batch', 403, tenant, headers, [refused, {...refused, sourceId:'source-' + other}]);
    }
    if (tenant !== probe) await request(intake, 202, tenant, headers, event);
    const ordinary = {...event, eventId:'ordinary-54', type:'API_CALL', action:'READ', occurredAt:undefined};
    await request(intake, 202, tenant, headers, ordinary);
    // Race retries against changes only after the originals have broker receipts.
    const changed = {...event, resource:'changed-54-' + expected(tenant)};
    await Promise.all([event, ordinary, {...changed, type:'API_CALL', action:'READ'},
      {...changed, eventId:ordinary.eventId}].map(body => request(intake, 202, tenant, headers, body)));
    if (tenant === 'load-01') {
      const alternate = JSON.parse(readFileSync('/tmp/credentials.json', 'utf8'))['source-probe'];
      await request(intake, 202, tenant, {...headers, 'X-Audit-Token':alternate}, event);
    }
  }));
  if (!first) console.log('Intake passed. 6 originals, 6 retries, 7 changes, 12 mixed batches and 3 raw logs denied.');
}

async function api() {
  const refs = JSON.parse(readFileSync(refsFile, 'utf8'));
  const alerts = new Map();
  const bearer = (t, role='auditors') => ({Authorization:'Bearer ' + token(t, ['customer-' + role])});
  for (const t of customers) {
    const owned = refs.canonical.filter(row => row.customer === t);
    const original = owned.find(row => row.id === 'shared-49');
    const totals = JSON.parse(await request(gateway + '/stats?from=' + new Date(Date.now() - 86400000).toISOString()
      + '&to=' + new Date(Date.now() + 60000).toISOString(), 200, t, bearer(t)));
    check(totals.totals.alerts === (t === 'load-01' ? 2 : 1) && totals.byType.DATA_EXPORT === 1
      && totals.byType.API_CALL === 1 && totals.totals.events === owned.length, 'Dashboard scope mismatch');
    const ordinary = JSON.parse(await request(gateway + '/audit-logs/ordinary-54', 200, t, bearer(t)));
    check(ordinary.event.eventType === 'API_CALL' && ordinary.event.action === 'READ'
      && ordinary.alerts.length === 0 && matches(owned.find(row => row.id === 'ordinary-54'), ordinary.context),
      'A conflicting export replaced the original or fired a rule');
    const detail = JSON.parse(await request(gateway + '/audit-logs/shared-49', 200, t, bearer(t)));
    const source = 'source-' + t;
    check(detail.context.sourceId === source && matches(original, detail.context), 'Event source or evidence mismatch');
    check(detail.event.resource === expected(t) && detail.context.evidenceKey.startsWith('customer_id=' + t + '/')
      && detail.alerts.length === 1, 'Overlapping ID was not isolated');
    const id = detail.alerts[0].alertId;
    check(id && ![...alerts.values()].includes(id), 'Missing or ambiguous alert');
    alerts.set(t, id);
    const alert = JSON.parse(await request(gateway + '/alerts/' + id, 200, t, bearer(t)));
    check(alert.alert.evidenceVerified && matches(original, alert.alert) && matches(original, alert.context)
      && alert.alert.eventId === original.id && refs.alerts.some(a => a.alert === id && a.customer === t
        && a.id === original.id && matches(a, alert.alert)), 'Alert snapshot mismatch');
    check(alert.alert.event.resource === expected(t) && alert.context.sourceId === source, 'Alert source or event mismatch');
    await request(gateway + '/reports/soc2?format=csv', 403, t, bearer(t));
    const csv = await request(gateway + '/reports/soc2?format=csv', 200, t, bearer(t,'analysts'));
    const [header, ...lastColumn] = csv.trimEnd().split('\r\n');
    // Nothing proves what a source that pushes through the API left out
    const status = /,(UNVERIFIED|INCOMPLETE)$/;
    check(header.endsWith(',source_id,coverage_status') && lastColumn.every(row => status.test(row)), 'CSV claims full coverage');
    const rows = lastColumn.map(row => row.replace(status, ''));
    check(rows.some(row => row.includes(',shared-49,')
      && row.includes(',' + expected(t) + ',') && row.endsWith(',' + source)), 'CSV source or event mismatch');
    await request(gateway + '/reports/soc2?format=text', 403, t, bearer(t));
    const text = await request(gateway + '/reports/soc2?format=text', 200, t, bearer(t,'analysts'));
    const lines = text.split('\n');
    check(rows.length === owned.length && text.endsWith('END OF REPORT, ' + owned.length + ' events\n')
      && /\nCoverage: (UNVERIFIED|INCOMPLETE)\nEND OF REPORT/.test(text)
      && lines.filter(line => line.includes(' | source=')).length === owned.length, 'Incomplete report');
    for (const row of owned) {
      check(rows.filter(line => line.includes(',' + row.id + ',' + row.type + ',' + row.action + ',')
        && line.endsWith(',' + row.key + ',' + row.digest + ',' + row.source)).length === 1, 'CSV evidence mismatch');
      check(lines.filter(line => line.includes(' | ' + row.id + ' | ')
        && line.endsWith(' | source=' + row.source + ' | ' + row.key + '#' + row.digest)).length === 1,
        'Text evidence mismatch');
    }
    check(lines.some(line => line.includes(' | shared-49 | ') && line.includes(' | ' + expected(t) + ' | ')
      && line.includes(' | source=' + source + ' | ')), 'Text report source or event mismatch');
    if (t === 'load-01') {
      check(rows.some(row => row.includes(',DATABASE_QUERY,UPDATE,shop,enrolled-orders,') && row.endsWith(',mysql-load-01')),
        'Missing MySQL source in CSV');
      check(lines.some(line => line.includes(' | DATABASE_QUERY | UPDATE | shop | enrolled-orders | ')
        && line.includes(' | source=mysql-load-01 | ')), 'Missing MySQL source in text report');
    }
    await request(gateway + '/audit-logs/shared-49', 401, t, {});
  }
  for (const [t, id] of alerts) {
    for (const other of customers.filter(c => c !== t)) {
      await request(gateway + '/alerts/' + id, 404, other, bearer(other));
      await request(gateway + '/alert-rules/rule-' + t, 404, other, bearer(other));
    }
  }
  console.log('Direct API passed. ' + requests + ' checks, all six ordered customer pairs.');
}

function version(e) {
  const t = e.customerId;
  if (e.eventId.startsWith('mysql-')) {
    check(t === 'load-01' && e.sourceId === 'mysql-load-01' && e.resource === 'enrolled-orders',
      'MySQL provenance mismatch');
    return 'collector';
  }
  const alternate = e.sourceId === 'source-probe';
  const changed = e.resource === 'changed-54-' + expected(t);
  const shared = e.eventId === 'shared-49';
  const exporting = shared !== changed;
  check((shared || e.eventId === 'ordinary-54') && e.userId === 'actor-' + t.slice(-2)
    && (alternate ? t === 'load-01' && shared && !changed : e.sourceId === 'source-' + t)
    && (changed || e.resource === expected(t))
    && e.type === (exporting ? 'DATA_EXPORT' : 'API_CALL') && e.action === (exporting ? 'EXPORT_CSV' : 'READ')
    && ((shared || changed) ? !e.arrivalTimestamp && Date.parse(e.timestamp) === Date.parse(readFileSync(when,'utf8'))
      : e.arrivalTimestamp === true), 'API version or provenance mismatch');
  return alternate ? 'other source' : changed ? 'changed' : 'original';
}

function evidence(stage) {
  const snapshot = JSON.parse(readFileSync(0, 'utf8'));
  const lines = readEvidence();
  const counts = reconcile(snapshot, lines);
  console.log(stage + ' reconciliation', JSON.stringify(counts));
  check(counts.objects > 0 && !counts.unconfirmedObjects && !counts.extraUploads,
    'Upload receipts do not match the independently verified evidence');
  for (const row of lines) {
    check(customers.includes(row.customer), 'Unexpected evidence customer');
    confined(row.customer, row.line);
    version(row.event);
  }
  const interrupted = probe + '/shared-49';
  if (stage === 'orphan') {
    check(!counts.complete && counts.orphanObjects === 1 && counts.lines === 1 && identity(lines[0]) === interrupted
      && !counts.canonical && !counts.alerts && !counts.batches && !counts.conflicts && !counts.replays,
      'Uncommitted upload was not detected as an orphan');
    writeFileSync('/tmp/upload-key', lines[0].key, {flag:'wx'});
    return;
  }
  const recovered = snapshot.publications.find(row => identity(row) === interrupted);
  check(recovered?.key === readFileSync('/tmp/upload-key', 'utf8'), 'Recovery lost original upload');
  if (stage === 'pending') {
    check(!counts.complete && counts.pending === 1 && counts.canonical === 1 && counts.lines === 1
      && counts.alerts === 1 && !counts.invalidAlerts && !counts.invalidBatches && !counts.missingPublications
      && !counts.missingLines && !counts.orphanLines && recovered.attempts === 1 && recovered.leased,
      'Missing pending obligation, matching bytes or first broker delivery');
    return;
  }
  check(stage === 'settled' && counts.complete && counts.conflicts === 7 && counts.alerts === 4,
    'Unresolved reconciliation differences');
  check(snapshot.publications.every(row => row.attempts === (row === recovered ? 2 : 1)),
    'Unexpected publication claims');
  const find = row => lines.find(line => line.key === row.key && line.digest === row.digest).event;
  for (const row of [...snapshot.canonical, ...snapshot.conflicts, ...snapshot.replays]) {
    const event = find(row);
    const kind = version(event);
    check(event.sourceId === row.source, 'Discrepancy source mismatch');
    if (snapshot.conflicts.includes(row)) {
      check(kind === 'other source' || kind === 'changed', 'Unchanged version quarantined');
    } else {
      check(kind === 'original' || kind === 'collector', 'Changed version escaped quarantine');
    }
  }
  for (const row of snapshot.canonical) {
    const event = find(row);
    check(row.type === event.type && row.action === event.action && row.resource === event.resource,
      'Database contradicts original evidence');
    const rule = row.id === 'shared-49' ? 'rule-' + row.customer
      : event.query?.includes('approved_mysql_49') ? 'rule-mysql' : null;
    const alerts = snapshot.alerts.filter(alert => identity(alert) === identity(row));
    check(rule ? alerts.length === 1 && alerts[0].rule === rule : !alerts.length, 'Unexpected or missing alert');
  }
  for (const customer of customers) {
    for (const id of ['shared-49','ordinary-54']) {
      const same = row => row.customer === customer && row.id === id;
      check(snapshot.canonical.some(same)
        && snapshot.conflicts.filter(row => same(row) && version(find(row)) === 'changed').length === 1,
        'Missing original or conflicting submission');
    }
    check(snapshot.replays.some(row => row.customer === customer && row.id === 'ordinary-54'),
      'Missing retry with new arrival timestamp');
  }
  writeFileSync(refsFile, JSON.stringify(snapshot), {mode:0o600, flag:'wx'});
}

function queue() {
  const lines = readFileSync(0, 'utf8').trimEnd().split('\n');
  const enriched = process.argv[4] === 'audit-events-enriched';
  check(enriched || process.argv[4] === 'audit-events', 'Missing topic observation');
  const refs = JSON.parse(readFileSync(refsFile, 'utf8'));
  const expectedRecords = new Map();
  for (const row of refs.canonical) {
    const id = identity(row);
    if (enriched) {
      expectedRecords.set(id, id === probe + '/shared-49' ? 2 : 1);
    } else if (row.id.startsWith('mysql-')) {
      expectedRecords.set(id + '/collector', 1);
    } else {
      expectedRecords.set(id + '/original', 2);
      expectedRecords.set(id + '/changed', 1);
    }
  }
  if (!enriched) expectedRecords.set('load-01/shared-49/other source', 1);
  let approved = 0;
  check(lines.length === Number(process.argv[3]), 'Missing queue entries');
  for (const line of lines) {
    const [headers, key, payload, ...extra] = line.split('\t');
    check(!extra.length && headers === 'NO_HEADERS' && customers.includes(key), 'Unexpected Kafka header or customer key');
    confined(key, line);
    let event;
    try { event = JSON.parse(payload); } catch { throw Error('Malformed event in queue'); }
    check(event.customerId === key && !event.rawLog, 'Queue ownership mismatch');
    const id = key + '/' + event.eventId;
    const kind = version(event);
    const name = enriched ? id : id + '/' + kind;
    check(expectedRecords.get(name) > 0, 'Unexpected queue record');
    expectedRecords.set(name, expectedRecords.get(name) - 1);
    if (enriched) {
      const original = refs.canonical.find(row => identity(row) === id);
      check(original.digest === hash('sha256', payload), 'Published bytes differ from canonical evidence');
    }
    if (event.query?.includes('approved_mysql_49')) approved++;
  }
  check(approved === 1 && [...expectedRecords.values()].every(count => count === 0), 'Missing source or replay');
  console.log('Verified keys, headers and payloads for ' + lines.length + ' records.');
}

switch (process.argv[2]) {
  case 'queue': queue(); break;
  case 'enroll':
    writeFileSync('/tmp/credentials.json',readFileSync(0),{mode:0o600,flag:'wx'});
    break;
  case 'probe': await send(true); break;
  case 'send': await send(false); break;
  case 'api': await api(); break;
  case 'evidence': evidence(process.argv[3]); break;
  default: throw Error('Unknown check');
}
