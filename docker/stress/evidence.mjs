// Run inside the loader with the VersityGW volume mounted read-only.
// --copy writes only validated, tab-separated references to stdout for verify.sql.
import {createHash, hash} from 'node:crypto';
import {once} from 'node:events';
import {createReadStream} from 'node:fs';
import {opendir} from 'node:fs/promises';
import {tenants, countFor, timestamp, totalEvents} from './fixture.mjs';

const root = '/data/auditflow-events';
const copy = process.argv.includes('--copy');
const types = ['AUTH_EVENT', 'DATABASE_QUERY', 'API_CALL'];
const actions = {DATA_EXPORT:'EXPORT_CSV', AUTH_EVENT:'LOGIN_SUCCESS', DATABASE_QUERY:'SELECT', API_CALL:'GET'};
const totals = {objects:0, lines:0, unique:0, replays:0};
const remaining = new Set(tenants);

// Bound memory to a bitmap for the largest tenant and one streamed object.
// In standalone mode retain 256 bits per ID to compare replays. In COPY mode
// Postgres compares every line digest to the original event instead.
const slots = 1 + Math.max(...tenants.map(countFor));
const seen = Buffer.alloc(Math.ceil(slots / 8));
const digests = copy ? null : Buffer.alloc(32 * slots);

async function emit(text) {
  if (!process.stdout.write(text)) await once(process.stdout, 'drain');
}

async function* files(folder = '') {
  for await (const entry of await opendir(root + '/' + folder)) {
    const key = folder + entry.name;
    if (entry.isDirectory()) yield* files(key + '/');
    else if (entry.isFile() && key.endsWith('.jsonl')) yield key;
    else throw Error('Unexpected entry in the evidence bucket');
  }
}

function eventIndex(line, tenant, day, limit) {
  let e;
  try { e = JSON.parse(line); }
  catch { throw Error('Invalid JSON in evidence for ' + tenant); }
  const sentinel = e?.eventId === 'private-' + tenant;
  const n = sentinel ? -1 : Number(String(e?.eventId).slice(4));
  if (!sentinel && (!Number.isSafeInteger(n) || n < 0 || n >= limit || e.eventId !== 'evt-' + n)) {
    throw Error('Unexpected event ID for ' + tenant);
  }
  const k = Math.max(n, 0);
  const type = k % 100 === 0 ? 'DATA_EXPORT' : types[k % 3];
  const when = timestamp(k);
  if (e.customerId !== tenant || e.sourceId !== 'source-' + tenant || e.userId !== tenant + '-user-' + k % 1000
      || e.resource !== tenant + '-resource-' + k % 31 || e.sessionId !== tenant + '-s-' + n
      || e.userAgent !== tenant + '-client' || e.type !== type || e.action !== actions[type]
      || Date.parse(e.timestamp) !== Date.parse(when) || day !== when.slice(0, 10)
      || e.query !== (type === 'DATABASE_QUERY' ? 'SELECT id FROM events WHERE marker=?' : undefined)
      || Object.hasOwn(e, 'rawLog') || line.includes('hide-this-literal')
      || line.match(/load-\d+/g)?.some(id => id !== tenant)) {
    throw Error('Wrong customer, event data, redaction or UTC day for ' + tenant);
  }
  return n < 0 ? limit : n;
}

async function verifyObject(key, tenant, day, expectedHash) {
  const limit = countFor(tenant);
  const objectHash = createHash('sha256');
  const decoder = new TextDecoder('utf-8', {fatal:true});
  let tail = '';
  let count = 0;
  for await (const chunk of createReadStream(root + '/' + key)) {
    objectHash.update(chunk);
    const lines = (tail + decoder.decode(chunk, {stream:true})).split('\n');
    tail = lines.pop();
    if (tail.length > 1024 * 1024) throw Error('Oversized evidence line for ' + tenant);
    let output = '';
    for (const line of lines) {
      const index = eventIndex(line, tenant, day, limit);
      const digest = hash('sha256', line, 'buffer');
      const mask = 1 << (index % 8);
      const offset = index >> 3;
      if (seen[offset] & mask) {
        if (digests && !digests.subarray(index * 32, (index + 1) * 32).equals(digest)) {
          throw Error('Different evidence for the same event in ' + tenant);
        }
        totals.replays++;
      } else {
        seen[offset] |= mask;
        if (digests) digest.copy(digests, index * 32);
        totals.unique++;
      }
      count++;
      if (copy) {
        const id = index === limit ? 'private-' + tenant : 'evt-' + index;
        output += [tenant, id, key, digest.toString('hex')].join('\t') + '\n';
      }
    }
    if (output) await emit(output);
  }
  if (!count || tail + decoder.decode() || objectHash.digest('hex') !== expectedHash) {
    throw Error('Empty, incomplete or corrupt object for ' + tenant);
  }
  totals.objects++;
  totals.lines += count;
}

// The depth-first walk finishes each tenant before entering the next.
let current;
let start = 0;
function finishTenant() {
  if (current && totals.unique - start !== countFor(current) + 1) {
    throw Error('Missing evidence for ' + current);
  }
}
for await (const key of files()) {
  const parts = /^customer_id=(load-\d+)\/day=(\d{4}-\d\d-\d\d)\/([0-9a-f]{64})\.jsonl$/.exec(key);
  if (!parts) throw Error('Invalid evidence key');
  const [, tenant, day, objectHash] = parts;
  if (tenant !== current) {
    finishTenant();
    if (!remaining.delete(tenant)) throw Error('Unexpected tenant partition');
    current = tenant;
    start = totals.unique;
    seen.fill(0);
  }
  await verifyObject(key, tenant, day, objectHash);
}
finishTenant();
if (remaining.size) throw Error('Missing evidence partitions for ' + [...remaining].join(', '));
if (totals.unique !== totalEvents) throw Error('Incomplete fixture coverage in evidence');
if (copy) await emit('DONE\t0\t0\t0\n');
console.error(JSON.stringify(totals));
