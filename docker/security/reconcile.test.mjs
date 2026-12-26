import test from 'node:test';
import assert from 'node:assert/strict';
import {hash} from 'node:crypto';
import {mkdtempSync, mkdirSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import { readEvidence, reconcile } from './reconcile.mjs';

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
