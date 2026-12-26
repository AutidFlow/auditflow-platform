import { hash } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

// The loader mounts the test evidence volume read-only. Never echo file names,
// JSON parser diagnostics or event identifiers from the manifest.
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
