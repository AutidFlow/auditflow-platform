// Shared by the checks that act as a customer or a source. Every answer is
// searched for another customer's identity before anything else is read in it.
import {setTimeout as sleep} from 'node:timers/promises';
import {token, tenants} from './fixture.mjs';

export const customers = tenants.slice(0, 3);
export const gateway = 'http://api-gateway-service:8080/api/v1';
export const intake = 'http://ingestion-service:8081/api/v1/events';
export const expected = t => 'marker-' + t.slice(-2);
export const bearer = (t, role='auditors') => ({Authorization:'Bearer ' + token(t, ['customer-' + role])});
const excluded = /excluded-49-secret|refused-49|withheld_mysql_49|af1_[0-9a-f]{64}/i;
let count = 0;
export const requests = () => count;

export function check(ok, reason) {
  if (!ok) throw Error(reason);
}
export function confined(tenant, value) {
  check(!excluded.test(value), 'Excluded marker');
  for (const other of customers.filter(c => c !== tenant)) {
    check(!value.includes(other) && !value.includes(expected(other))
      && !value.includes('actor-' + other.slice(-2)), 'Foreign customer marker');
  }
  if (tenant !== 'load-01') {
    check(!/approved_mysql_49|enrolled-orders|mysql-load-01/.test(value), 'Foreign collector marker');
  }
}
export async function answer(url, status, tenant, headers, payload) {
  const response = await fetch(url, {method: payload ? 'POST' : 'GET', headers,
    body: payload && JSON.stringify(payload), signal:AbortSignal.timeout(15000), redirect:'error'});
  const body = await response.text();
  count++;
  if (response.status === 429 && status !== 429) {
    // The drills read more in a minute than a customer may. Wait as told.
    confined(tenant, body);
    await sleep(1000 * Number(response.headers.get('retry-after') || 1));
    return answer(url, status, tenant, headers, payload);
  }
  check(response.status === status, 'HTTP ' + response.status + ' instead of ' + status + ' at ' + new URL(url).pathname);
  confined(tenant, body + JSON.stringify([...response.headers]));
  // The second source belongs to load-01. Its report names it and nothing it sent.
  const content = tenant === 'load-01' ? body.replace(/^Source source-probe \(api\): UNVERIFIED, .*$/m, '') : body;
  check(!/changed-54|source-probe/.test(content), 'Quarantine leaked through HTTP');
  if (status >= 400) check(!/marker-0|load-0|actor-0|shared-49|ordinary-54|enrolled-orders/.test(body), 'Denied response disclosed data');
  return {body, headers:response.headers};
}
export const request = async (...args) => (await answer(...args)).body;

const columns = 'record,occurred_at,event_id,type,action,user_id,resource,ip_address,risk,anomalous,controls,evidence_key,'
  + 'evidence_sha256,source_id,coverage_status,confirmed_through,gap_count,gaps,set_aside,set_aside_undated,pending,lost,'
  + 'conflicts,conflicts_undated,expired_before,interruptions';
/** The line about the period by column, and the event lines without their record type and coverage. */
export function readReport(csv) {
  const [header, first, ...lines] = csv.trimEnd().split('\r\n');
  check(header === columns, 'Unexpected CSV header');
  const cells = first.split(/,(?=(?:[^"]*"[^"]*")*[^"]*$)/);
  const names = columns.split(',');
  const coverage = Object.fromEntries(names.map((name, i) => [name, cells[i]]));
  check(cells.length === names.length && coverage.record === 'coverage', 'CSV says nothing about its period');
  const end = ',' + coverage.coverage_status + ','.repeat(names.length - names.indexOf('coverage_status') - 1);
  check(lines.every(line => line.startsWith('event,') && line.endsWith(end)), 'CSV line without its coverage');
  return {coverage, rows:lines.map(line => line.slice('event,'.length, -end.length))};
}
