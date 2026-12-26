// Public HTTP probes from the isolated loader. Never print response bodies.
import {isDeepStrictEqual} from 'node:util';
import {token} from './fixture.mjs';

const gateway = 'http://api-gateway-service:8080';
const ingestion = 'http://ingestion-service:8081';
const services = [gateway, ingestion, 'http://enrichment-service:8082', 'http://alerting-service:8083'];

async function request(url, status, options = {}) {
  const response = await fetch(url, {...options, redirect: 'error', signal: AbortSignal.timeout(15000)});
  if (response.status !== status) throw Error('Unexpected HTTP ' + response.status + ' at ' + url);
  try {
    return await response.json();
  } catch {
    throw Error('Expected JSON at ' + url);
  }
}

let probes = 0;
for (const service of services) {
  for (const path of ['/liveness', '/readiness', '']) {
    const url = service + '/actuator/health' + path;
    const body = await request(url, 200);
    // Spring can list the two probe names at the root. No other metadata.
    if (!isDeepStrictEqual(body, {status: 'UP'}) &&
        !(path === '' && isDeepStrictEqual(body, {status: 'UP', groups: ['liveness', 'readiness']}))) {
      throw Error('Unexpected public health response at ' + url);
    }
    probes++;
  }
}
if (probes !== 12) throw Error('Incomplete health probes');

const me = gateway + '/api/v1/me';
const spoofed = await request(me, 401, {headers: {'X-Customer-Id': 'load-01', 'X-Roles': 'operator'}});
const signed = await request(me, 200, {headers: {Authorization: 'Bearer ' + token('load-01')}});
if (spoofed.error !== 'unauthenticated' || signed.customerId !== 'load-01' ||
    signed.subject !== 'subject-load-01-customer-auditors' || !isDeepStrictEqual(signed.permissions, [])) {
  throw Error('Unexpected gateway identity or permissions');
}
// The enrolled submissions in check.mjs exercise the permitted counterpart.
const unsigned = await request(ingestion + '/api/v1/events', 401, {
  method: 'POST', headers: {'Content-Type': 'application/json'},
  body: JSON.stringify({customerId: 'load-01', eventId: 'refused-49', type: 'DATA_EXPORT',
    userId: 'actor-01', action: 'EXPORT_CSV', resource: 'marker-01'})
});
if (unsigned.error !== 'unauthenticated') throw Error('Unexpected intake refusal');
console.log('Packaged controls passed. 12 minimal health responses, signed access and 2 unauthorized requests.');
