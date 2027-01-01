// Disposable test identity provider for a disconnected Docker network.
// Only the public key is served. Worker processes sign their fixtures locally.
import { generateKeyPairSync, sign } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { pathToFileURL } from 'node:url';

function setting(name, fallback, min, max) {
  const value = Number(process.env[name] || fallback);
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw Error(`${name} must be ${min}..${max}`);
  }
  return value;
}
export const tenants = Array.from({length:setting('TENANTS',16,16,100)},
  (_, i) => 'load-' + String(i+1).padStart(2, '0'));
export const perTenant = setting('PER_TENANT',125000,500,500000);
// Only a measured run sets the volume of the largest customer itself.
const largest = setting('LARGEST', 4 * perTenant + setting('EXTRA_EVENTS',0,0,42), 500, 2000042);
export const countFor = tenant => tenant === tenants[0] ? largest : perTenant;
export const totalEvents = tenants.reduce((total,tenant) => total + countFor(tenant) + 1, 0);
let credentials;
export function ingestionToken(tenant) {
  credentials ??= JSON.parse(readFileSync('/tmp/credentials.json', 'utf8'));
  const token = credentials['source-' + tenant];
  if (typeof token !== 'string') throw Error('Missing synthetic enrollment');
  return token;
}
const key = '/tmp/identity.pem';
const epoch = '/tmp/day';
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const pair = generateKeyPairSync('rsa', {modulusLength:2048});
  writeFileSync(key, pair.privateKey.export({type:'pkcs8',format:'pem'}), {mode:0o600});
  const jwks = JSON.stringify({keys:[{...pair.publicKey.export({format:'jwk'}), kid:'local', use:'sig', alg:'RS256'}]});
  writeFileSync(epoch, String(Math.floor(Date.now()/86400000)*86400000));
  createServer((req,res) => {
    if (req.url !== '/jwks') return res.writeHead(404).end();
    res.writeHead(200, {'content-type':'application/json'}).end(jwks);
  }).listen(7777);
}

const midnight = Number(readFileSync(epoch, 'utf8'));
export const from = new Date(midnight - 86400000 * 7).toISOString();
// Stats use processing time for alerts, even when a run crosses midnight.
export const to = new Date(midnight + 2*86400000).toISOString();
// Two hundred events share each instant. Keep the largest timeline inside
// the week. The extra bucket supplies an exclusive upper bound for dry runs.
const buckets = Math.ceil(largest / 200);
const step = Math.min(173000, Math.floor(7*86400000 / buckets));
const times = Array.from({length:buckets + 1}, (_, i) =>
  new Date(midnight - 7*86400000 + i * step).toISOString());
export const timestamp = n => times[Math.floor(n / 200)];
// The default also applies to every token handed to a separate pair reader.
export function token(tenant, groups = ['customer-auditors'], subject = 'subject-'+tenant+'-'+groups.join('-')) {
  const now = Math.floor(Date.now()/1000);
  const encode = data => Buffer.from(JSON.stringify(data)).toString('base64url');
  const payload = {sub:subject, 'custom:customer_id':tenant, aud:'local-stress', iss:'https://issuer.invalid/local',
    token_use:'id', 'custom:grant_version':'1', auth_time:now, iat:now, exp:now+7200, 'cognito:groups': groups};
  const data = encode({alg:'RS256',kid:'local'})+'.'+encode(payload);
  return data+'.'+sign('RSA-SHA256', Buffer.from(data), readFileSync(key)).toString('base64url');
}
