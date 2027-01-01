import { hash } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

// The loader mounts the test evidence volume read-only. Never echo file names,
// JSON parser diagnostics or event identifiers from the manifest.
/** Microseconds since 1970. The gateway compares them, and Date.parse drops everything below a millisecond. */
export function micros(time) {
  const [, seconds, fraction = '', zone] = /^(.+:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)$/.exec(time) ?? [];
  const at = Date.parse(seconds + zone);
  if (Number.isNaN(at)) throw Error('Not a time with a zone');
  return at * 1000 + Number(fraction.padEnd(6, '0').slice(0, 6));
}

export function readEvidence(root = '/data/auditflow-events') {
  const lines = [];
  for (const file of readdirSync(root, {recursive:true, withFileTypes:true})) {
    if (file.isDirectory()) continue;
    const path = join(file.parentPath, file.name);
    const key = path.slice(root.length + 1);
    const match = /^customer_id=([^/]+)\/day=(\d{4}-\d\d-\d\d)\/([0-9a-f]{64})\.jsonl$/.exec(key);
    if (!match || !file.isFile()) throw Error('Unexpected evidence path');
    const bytes = readFileSync(path);
    if (hash('sha256', bytes) !== match[3] || bytes.at(-1) !== 10 || bytes.includes(13)) {
      throw Error('Object digest or framing mismatch');
    }
    const text = new TextDecoder('utf8', {fatal:true, ignoreBOM:true}).decode(bytes);
    for (const line of text.slice(0, -1).split('\n')) {
      let event;
      try { event = JSON.parse(line); } catch { throw Error('Malformed evidence line'); }
      if (event.customerId !== match[1] || !event.eventId || !event.timestamp.startsWith(match[2]) || event.rawLog) {
        throw Error('Evidence scope mismatch');
      }
      lines.push({customer:event.customerId, id:event.eventId, key, objectDigest:match[3], digest:hash('sha256', line), line, event});
    }
  }
  return lines;
}

// Match both ways. A repeated line can legitimately occur in another object,
// but only a recorded reference accounts for that particular copy.
const pointer = ({customer, id, key, digest}) => JSON.stringify([customer, id, key, digest]);
const identity = ({customer, id}) => JSON.stringify([customer, id]);
const upload = ({bucket, customer, key, objectDigest}) => JSON.stringify([bucket, customer, key, objectDigest]);

export function reconcile(snapshot, lines) {
  // Compare receipts to independently checked object bytes, including
  // uploads that have not yet reached the canonical event transaction.
  const objects = new Set(lines.map(line => upload({...line, bucket:'auditflow-events'})));
  const uploads = new Set(snapshot.uploads.map(upload));
  const references = [...snapshot.canonical, ...snapshot.conflicts, ...snapshot.replays];
  const known = new Set(references.map(pointer));
  const keys = new Set(references.map(row => row.key));
  const orphans = lines.filter(line => !known.has(pointer(line)));
  const stored = new Map(lines.map(line => [pointer(line), line]));
  const first = new Map(snapshot.canonical.map(row => [identity(row), row]));
  const discrepancies = [...snapshot.conflicts, ...snapshot.replays];
  const canonical = new Set(snapshot.canonical.map(pointer));
  const obligations = new Set(snapshot.publications.map(pointer));
  const logicalAlerts = new Set(snapshot.alerts.map(row => JSON.stringify([identity(row), row.rule])));
  const batches = Map.groupBy(snapshot.publications, row => row.batch);
  let invalidBatches = 0;
  for (const rows of batches.values()) {
    const batch = rows[0];
    if (batch.pending) {
      const payload = rows.map(row => stored.get(pointer(row))?.line).join('\n') + '\n';
      if (hash('sha256', payload) !== batch.payloadDigest) invalidBatches++;
    } else if (batch.pending !== false || !(batch.attempts > 0) || batch.payloadDigest !== null || batch.leased !== false) {
      invalidBatches++;
    }
  }
  const counts = {
    objects: objects.size,
    uploads: snapshot.uploads.length,
    unconfirmedObjects: [...objects].filter(object => !uploads.has(object)).length,
    extraUploads: snapshot.uploads.length - uploads.size + [...uploads].filter(row => !objects.has(row)).length,
    lines: lines.length,
    canonical: first.size,
    conflicts: snapshot.conflicts.length,
    replays: snapshot.replays.length,
    batches: batches.size,
    pending: snapshot.publications.filter(row => row.pending).length,
    settled: snapshot.publications.filter(row => !row.pending).length,
    invalidBatches,
    missingPublications: snapshot.canonical.filter(row => !obligations.has(pointer(row))).length,
    extraPublications: snapshot.publications.length - obligations.size
      + snapshot.publications.filter(row => !canonical.has(pointer(row))).length,
    alerts: snapshot.alerts.length,
    invalidAlerts: snapshot.alerts.length - logicalAlerts.size
      + snapshot.alerts.filter(row => !canonical.has(pointer(row))).length,
    orphanObjects: new Set(orphans.filter(row => !keys.has(row.key)).map(row => row.key)).size,
    orphanLines: orphans.length,
    missingLines: references.filter(row => !stored.has(pointer(row))).length,
    invalidLinks: discrepancies.filter(row => {
      const original = first.get(identity(row));
      return !original || row.canonicalKey !== original.key || row.canonicalDigest !== original.digest;
    }).length + snapshot.conflicts.filter(row => row.digest === row.canonicalDigest).length,
  };
  counts.complete = counts.canonical > 0 && first.size === snapshot.canonical.length
    && !counts.unconfirmedObjects && !counts.extraUploads
    && known.size === references.length && !counts.missingLines && !counts.orphanLines && !counts.invalidLinks
    && !counts.pending && !counts.invalidBatches && !counts.missingPublications
    && !counts.extraPublications && !counts.invalidAlerts;
  return counts;
}

// Java leaves out trailing zeros and Postgres stores microseconds
const precise = time => time.replace(/(?:\.(\d+))?Z$/, (_, fraction = '') => '.' + fraction.padEnd(6, '0').slice(0, 6) + 'Z');
const submission = event => JSON.stringify([event.customerId, event.eventId, event.sourceId, event.type, event.action,
  event.resource, event.userId, precise(event.occurredAt ?? event.timestamp)]);
const columns = row => submission({customerId:row.customer, eventId:row.id, sourceId:row.source, type:row.type,
  action:row.action, resource:row.resource, userId:row.user, occurredAt:row.at});

/**
 * Starts from what senders were told was accepted. The database cannot show an
 * event that it lost. Unlike reconcile, this must be given the whole ledger.
 *
 * @param ledger     one entry per acknowledgement, retries included
 * @param alertFor   the rule and outcome that an event has to have, or a falsy value for none
 * @param superseded keys of objects that a restored database did not know. Their events are stored
 *                   again under other keys. They count as explained if every line has such a copy.
 * @param unalerted  how many events alerting is known to have set aside. Any other number is a difference.
 */
export function account(ledger, snapshot, lines, alertFor, superseded = new Set(), unalerted = 0) {
  const references = [...snapshot.canonical, ...snapshot.conflicts, ...snapshot.replays];
  const known = new Set(references.map(pointer));
  const content = ({customer, id, digest}) => JSON.stringify([customer, id, digest]);
  const copies = new Set(references.map(content));
  // Without its receipt it stays an unconfirmed object
  const received = new Set(snapshot.uploads.map(upload));
  const receiptOf = line => upload({...line, bucket:'auditflow-events'});
  const old = new Map([...Map.groupBy(lines, line => line.key)].filter(([key, copy]) => superseded.has(key)
    && received.has(receiptOf(copy[0])) && copy.every(line => !known.has(pointer(line)) && copies.has(content(line))))
    .map(([key, copy]) => [key, receiptOf(copy[0])]));
  const found = reconcile({...snapshot, uploads:snapshot.uploads.filter(row => old.get(row.key) !== upload(row))},
    lines.filter(line => !old.has(line.key)));

  const events = new Map(lines.map(line => [pointer(line), line.event]));
  const submitted = row => events.has(pointer(row)) ? submission(events.get(pointer(row))) : null;
  const accepted = new Map(ledger.map(event => [submission(event), {customer:event.customerId, id:event.eventId}]));
  const stored = new Map(snapshot.canonical.map(row => [identity(row), submitted(row)]));
  const canonical = new Set(stored.values());
  const conflicts = new Set(snapshot.conflicts.map(submitted));
  const receiptsOf = consumer => new Set(snapshot.setAside.filter(row => row.consumer === consumer).map(identity));
  const [givenUp, unchecked] = [receiptsOf('enrichment'), receiptsOf('alerting')];
  const alerts = Map.groupBy(snapshot.alerts, identity);
  const counts = {...found, acknowledged:ledger.length, submissions:accepted.size, stored:0, inConflict:0, setAside:0, missing:0,
    unacknowledged:[...canonical].filter(event => !accepted.has(event)).length,
    falseConflicts:snapshot.conflicts.filter(row => submitted(row) === stored.get(identity(row))).length,
    wrongRows:snapshot.canonical.filter(row => events.has(pointer(row)) && columns(row) !== submitted(row)).length,
    missingAlerts:0, wrongAlerts:0, unalerted:0, supersededObjects:old.size,
    unattributed:snapshot.setAside.filter(row => row.customer === null).length};
  for (const [event, sender] of accepted) {
    if (canonical.has(event)) counts.stored++;
    else if (conflicts.has(event)) counts.inConflict++;
    else if (givenUp.has(identity(sender)) && !stored.has(identity(sender))) counts.setAside++;
    else counts.missing++;
  }
  for (const row of snapshot.canonical) {
    const expected = events.has(pointer(row)) && alertFor(events.get(pointer(row)));
    const raised = alerts.get(identity(row)) ?? [];
    if (!raised.length && expected) {
      if (unchecked.has(identity(row))) counts.unalerted++;
      else counts.missingAlerts++;
    } else if (raised.length && (!expected || raised.length > 1
        || raised[0].rule !== expected.rule || raised[0].delivery !== expected.delivery)) {
      counts.wrongAlerts++;
    }
  }
  counts.complete = found.complete && !counts.missing && !counts.unacknowledged && !counts.falseConflicts
    && !counts.wrongRows && !counts.missingAlerts && !counts.wrongAlerts && counts.unalerted === unalerted;
  return counts;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const result = reconcile(JSON.parse(readFileSync(0, 'utf8')), readEvidence());
    console.log(JSON.stringify(result));
    if (!result.complete) process.exitCode = 1;
  } catch {
    console.error('Cannot reconcile snapshot or evidence objects');
    process.exitCode = 1;
  }
}
