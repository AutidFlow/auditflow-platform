import test from 'node:test';
import assert from 'node:assert/strict';
import {hash} from 'node:crypto';
import {mkdtempSync, mkdirSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import { account, micros, readEvidence, reconcile } from './reconcile.mjs';

const event = { customer: 'synthetic', id: 'same', key: 'one', digest: 'a', objectDigest: 'first' };
const extra = { ...event, key: 'two', objectDigest: 'second' };
const upload = ({customer, key, objectDigest}) => ({bucket:'auditflow-events', customer, key, objectDigest});
const publication = { ...event, attempts: 1, pending: false, batch: 1, payloadDigest: null, leased: false };
const snapshot = { canonical: [event], conflicts: [], replays: [], publications: [publication], alerts: [], uploads: [upload(event)] };

test('every object requires exactly one matching receipt and each receipt needs its object', () => {
  assert.equal(reconcile(snapshot, [event]).complete, true);
  const receipt = upload(event);
  for (const uploads of [[], [receipt, receipt], [receipt, upload(extra)], [{...receipt, bucket:'other'}],
    [{...receipt, customer:'other'}], [{...receipt, objectDigest:event.digest}]]) {
    assert.equal(reconcile({...snapshot, uploads}, [event]).complete, false);
  }
  assert.equal(reconcile(snapshot, [event, extra]).unconfirmedObjects, 1);
});

test('an unreferenced batch stays an orphan even if its line digest matches', () => {
  const result = reconcile(snapshot, [event, extra]);
  assert.equal(result.orphanObjects, 1);
  assert.equal(result.orphanLines, 1);
  assert.equal(result.complete, false);
});

test('a recorded retry is accounted for, but both original and new lines must exist', () => {
  const replay = { ...extra, canonicalKey: event.key, canonicalDigest: event.digest };
  const recorded = { ...snapshot, replays: [replay], uploads: [upload(event), upload(extra)] };
  assert.equal(reconcile(recorded, [event, extra]).complete, true);
  assert.equal(reconcile(recorded, [event]).missingLines, 1);
  assert.equal(reconcile(recorded, [extra]).complete, false);
  const wrong = { ...replay, canonicalKey: 'other' };
  assert.equal(reconcile({ ...snapshot, replays: [wrong] }, [event, extra]).invalidLinks, 1);
  assert.equal(reconcile({ ...snapshot, conflicts: [replay] }, [event, extra]).complete, false);
});

test('each canonical event requires one settled publication and any alerts must match exactly', () => {
  for (const publications of [[], [publication, publication], [{ ...publication, attempts: 0 }],
    [{ ...publication, digest: 'b' }], [{ ...publication, pending: true }], [{ ...publication, pending: undefined }]]) {
    assert.equal(reconcile({ ...snapshot, publications }, [event]).complete, false);
  }
  const alert = { ...event, rule: 'match' };
  assert.equal(reconcile({ ...snapshot, alerts: [alert] }, [event]).complete, true);
  for (const alerts of [[alert, alert], [{ ...alert, customer: 'other' }], [{ ...alert, key: 'other' }]]) {
    assert.equal(reconcile({ ...snapshot, alerts }, [event]).complete, false);
  }
});

test('verify raw file bytes and pending payload with LF, individual line without LF', () => {
  const root = mkdtempSync(tmpdir() + '/proof-');
  const folder = 'customer_id=synthetic/day=2026-01-01';
  mkdirSync(root + '/' + folder, {recursive:true});
  const line = '{"customerId":"synthetic","eventId":"same","timestamp":"2026-01-01T00:00:00Z"}';
  const fileDigest = hash('sha256', line + '\n');
  const key = folder + '/' + fileDigest + '.jsonl';
  writeFileSync(root + '/' + key, line + '\n');
  const canonical = [{ ...event, key, digest:hash('sha256', line) }];
  const check = payloadDigest => reconcile({ ...snapshot, canonical, uploads:[upload({...canonical[0], objectDigest:fileDigest})],
    publications:[{ ...publication, ...canonical[0], pending:true, payloadDigest }] }, readEvidence(root));
  assert.equal(check(fileDigest).invalidBatches, 0);
  assert.equal(check(fileDigest).unconfirmedObjects, 0);
  assert.equal(check(fileDigest).extraUploads, 0);
  assert.equal(check(fileDigest).pending, 1);
  assert.equal(check(canonical[0].digest).invalidBatches, 1);
  writeFileSync(root + '/' + key, line + ' \n');
  assert.throws(() => readEvidence(root), /digest/);
});

// What senders were told, which nothing in the database can change.
const submitted = (customer, id, resource = 'orders') => ({customerId:customer, eventId:id, sourceId:'api-' + customer,
  type:'DATA_EXPORT', action:'EXPORT', resource, userId:'someone', occurredAt:'2026-01-01T00:00:00.5Z'});
const line = (event, key, digest = event.customerId + event.eventId + event.resource) =>
  ({customer:event.customerId, id:event.eventId, key, digest, objectDigest:key, event});
const row = ({customer, id, key, digest, event}) => ({customer, id, key, digest, source:event.sourceId, type:event.type,
  action:event.action, resource:event.resource, user:event.userId, at:event.occurredAt});
const exported = event => event.type === 'DATA_EXPORT' && {rule:'rule-' + event.customerId, delivery:'SENT'};
function accepted() {
  const ledger = [submitted('one', 'shared'), submitted('two', 'shared'), submitted('two', 'shared', 'changed'),
    submitted('one', 'shared')];
  const lines = [line(ledger[0], 'a'), line(ledger[1], 'b'), line(ledger[2], 'c')];
  const canonical = lines.slice(0, 2).map(row);
  return {ledger, lines, snapshot: {
    canonical, replays:[], setAside:[], uploads:lines.map(upload),
    conflicts:[{...row(lines[2]), canonicalKey:'b', canonicalDigest:lines[1].digest}],
    publications:canonical.map((event, batch) => ({...event, batch, attempts:1, pending:false, payloadDigest:null, leased:false})),
    alerts:canonical.map(event => ({...event, rule:'rule-' + event.customer, delivery:'SENT'})),
  }};
}
const accounted = ({ledger, snapshot, lines}, superseded, unalerted) =>
  account(ledger, snapshot, lines, exported, superseded, unalerted);

test('every accepted submission is a stored row or a conflict, with its evidence and its alert', () => {
  const {complete, submissions, stored, inConflict, missing} = accounted(accepted());
  assert.deepEqual({complete, submissions, stored, inConflict, missing},
    {complete:true, submissions:3, stored:2, inConflict:1, missing:0});
});

test('an accepted event without a row is missing, even where another customer has the same ID', () => {
  const found = accepted();
  for (const table of ['canonical', 'publications', 'alerts']) {
    found.snapshot[table] = found.snapshot[table].filter(event => event.customer !== 'one');
  }
  found.lines.shift();
  found.snapshot.uploads.shift();
  assert.equal(reconcile(found.snapshot, found.lines).complete, true, 'the database alone shows nothing');
  assert.equal(accounted(found).missing, 1);
  assert.equal(accounted(found).complete, false);
  found.snapshot.setAside = [{consumer:'enrichment', customer:'two', id:'shared'}];
  assert.equal(accounted(found).missing, 1);
  found.snapshot.setAside = [{consumer:'alerting', customer:'one', id:'shared'}];
  assert.equal(accounted(found).missing, 1);
  found.snapshot.setAside = [{consumer:'enrichment', customer:'one', id:'shared'}];
  assert.equal(accounted(found).missing, 0);
  assert.equal(accounted(found).setAside, 1);
});

test('a wrong digest and a row that nobody was told about are differences', () => {
  const wrong = accepted();
  wrong.snapshot.canonical[0].digest = 'other';
  assert.equal(accounted(wrong).missingLines, 1);
  assert.equal(accounted(wrong).complete, false);
  const extra = accepted();
  extra.ledger = extra.ledger.filter(event => event.customerId !== 'one');
  assert.equal(accounted(extra).unacknowledged, 1);
  assert.equal(accounted(extra).complete, false);
});

test('an event stored for another user or at another time is not the one that was accepted', () => {
  const precise = accepted();
  precise.lines[0].event = {...precise.lines[0].event, occurredAt:undefined, timestamp:'2026-01-01T00:00:00.500000Z'};
  assert.equal(accounted(precise).complete, true);
  for (const changed of [{userId:'someone-else'}, {userId:undefined}, {occurredAt:'2020-01-01T00:00:00.5Z'},
    {occurredAt:'2026-01-01T00:00:00.500001Z'}]) {
    const found = accepted();
    const event = {...found.lines[0].event, ...changed};
    found.lines[0].event = event;
    Object.assign(found.snapshot.canonical[0], {user:event.userId, at:event.occurredAt});
    assert.equal(accounted(found).missing, 1);
    assert.equal(accounted(found).complete, false);
  }
  for (const changed of [{user:'someone-else'}, {at:'2020-01-01T00:00:00.5Z'}, {resource:'other'}]) {
    const found = accepted();
    Object.assign(found.snapshot.canonical[0], changed);
    assert.equal(accounted(found).wrongRows, 1, 'the evidence is right and the row is not');
    assert.equal(accounted(found).complete, false);
  }
});

test('an alert must exist, be the expected one and be settled, unless alerting is known to have set the event aside', () => {
  const lost = accepted();
  const [alert] = lost.snapshot.alerts.splice(0, 1);
  assert.equal(accounted(lost).missingAlerts, 1);
  assert.equal(accounted(lost).complete, false);
  lost.snapshot.setAside = [{consumer:'alerting', customer:'two', id:'shared'}, {consumer:'enrichment', customer:'one', id:'shared'}];
  assert.equal(accounted(lost).missingAlerts, 1);
  lost.snapshot.setAside.push({consumer:'alerting', customer:'one', id:'shared'});
  assert.equal(accounted(lost).missingAlerts, 0);
  assert.equal(accounted(lost).unalerted, 1);
  assert.equal(accounted(lost).complete, false, 'nobody expected that');
  assert.equal(accounted(lost, undefined, 1).complete, true);
  assert.equal(accounted(accepted(), undefined, 1).complete, false);
  for (const wrong of [{...alert, rule:'other'}, {...alert, delivery:'PENDING'}, {...alert, delivery:'FAILED'}]) {
    const found = accepted();
    found.snapshot.alerts[0] = wrong;
    assert.equal(accounted(found).complete, false);
  }
});

test('an object from before a restore is explained only if it was listed and every line is stored again', () => {
  const found = accepted();
  const copy = {...found.lines[0], key:'old', objectDigest:'old'};
  found.lines.push(copy);
  found.snapshot.uploads.push(upload(copy));
  assert.equal(accounted(found).complete, false);
  assert.equal(accounted(found, new Set(['old'])).complete, true);
  assert.equal(accounted(found, new Set(['old'])).supersededObjects, 1);
  found.lines.push({...copy, id:'never-stored'});
  assert.equal(accounted(found, new Set(['old'])).complete, false);
  found.lines.pop();
  found.snapshot.uploads.pop();
  assert.equal(accounted(found, new Set(['old'])).complete, false);
});

test('times in the same millisecond keep their order, in every precision', () => {
  const from = '2026-12-31T22:10:00.123457Z';
  assert.ok(micros('2026-12-31T22:10:00.123456Z') < micros(from));
  // The product keeps the nanoseconds in the evidence and rounds what it stores.
  assert.equal(micros('2026-12-31T22:10:00.123456500Z'), micros(from));
  assert.equal(micros('2026-12-31T22:10:00.123457499Z'), micros(from));
  assert.equal(micros('2026-12-31T22:10:00.999999500Z'), micros('2026-12-31T22:10:01Z'));
  assert.ok(micros('2026-12-31T22:10:00.124Z') > micros(from));
  assert.equal(micros('2026-12-31T22:10:00Z'), Date.parse('2026-12-31T22:10:00Z') * 1000);
  assert.equal(micros('2026-12-31T17:10:00.123457-05:00'), micros(from));
  assert.throws(() => micros('2026-12-31T22:10:00'));
  assert.throws(() => micros('yesterday'));
});

test('a retry under the same content must not be quarantined as a conflict', () => {
  const found = accepted();
  const again = {...found.lines[0], key:'d', objectDigest:'d', digest:'again'};
  found.lines.push(again);
  found.snapshot.uploads.push(upload(again));
  const reference = {...row(again), canonicalKey:'a', canonicalDigest:found.lines[0].digest};
  assert.equal(accounted({...found, snapshot:{...found.snapshot, replays:[reference]}}).complete, true);
  found.snapshot.conflicts.push(reference);
  assert.equal(accounted(found).falseConflicts, 1);
  assert.equal(accounted(found).complete, false);
});
