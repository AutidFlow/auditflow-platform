// Keep the exact same credentials across the primary commit. Tests use the
// isolated loader tmpfs, never a credential in a log or process argument.
import {readFileSync, writeFileSync, unlinkSync} from 'node:fs';
import {gateways, intakes} from './copies.mjs';
import {ingestionToken, token} from './fixture.mjs';

const before = process.argv[2] === 'before';
const path = '/tmp/withdrawal.jwt';
const tenant = 'load-01';
if (before) writeFileSync(path, token(tenant, ['customer-auditors'], 'withdrawal-probe'),
  {mode: 0o600, flag: 'wx'});
const bearer = readFileSync(path, 'utf8');
const excluded = 'excluded-probe-literal';
const event = {eventId:'denied-probe', customerId:tenant, type:'API_CALL',
  occurredAt:new Date().toISOString(), action:'GET', resource:'synthetic', userId:'test'};

async function check(url, status, headers, payload) {
  const response = await fetch(url, {method:payload ? 'POST' : 'GET', headers,
    body:payload && JSON.stringify(payload), signal:AbortSignal.timeout(12000)});
  const body = await response.text();
  if (response.status !== status || body.includes(excluded)
      || (status !== 200 && (body.includes(tenant) || body.includes('load-02')))) {
    throw Error('Security probe expected ' + status + ', got ' + response.status + ' or unsafe response');
  }
  if (status === 200 && JSON.parse(body).customerId !== tenant) throw Error('Wrong effective customer');
}
const credentials = {'X-Audit-Token':ingestionToken('probe'), 'Content-Type':'application/json'};
// A withdrawal has to hold at every copy.
for (const gateway of gateways) await check(gateway + '/me', before ? 200 : 403, {Authorization:'Bearer ' + bearer});
for (const intake of intakes) {
  if (before) {
    await check(intake, 400, credentials, {...event,rawLog:excluded});
    await check(intake + '/batch', 403, credentials, [event, {...event,sourceId:'source-load-02'}]);
  } else {
    await check(intake, 401, credentials, event);
  }
}
if (!before) {
  for (const gateway of gateways) await check(gateway + '/me', 200, {Authorization:'Bearer ' + token(tenant)});
  unlinkSync(path);
}
console.log(before ? 'Active grant, field rejection and source isolation verified.'
  : 'First requests after withdrawal refused. Independent identity still active.');
