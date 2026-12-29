// The synthetic events, and how both load profiles submit them.
import {renameSync, writeFileSync} from 'node:fs';
import {ingestionToken, timestamp} from './fixture.mjs';

const endpoint = 'http://ingestion-service:8081/api/v1/events/batch';

// The runner compares these receipts with what is stored.
export function saveReceipts(receipts) {
  const tmp = '/tmp/intake-' + process.pid + '.tmp';
  writeFileSync(tmp, JSON.stringify(receipts), {mode:0o600});
  renameSync(tmp, '/tmp/intake.json');
}
export function event(tenant,n) {
  const isPrivate = n < 0;
  const k = isPrivate ? 0 : n;
  const type = k%100 === 0 ? 'DATA_EXPORT' : ['AUTH_EVENT','DATABASE_QUERY','API_CALL'][k%3];
  const action = {DATA_EXPORT:'EXPORT_CSV', AUTH_EVENT:'LOGIN_SUCCESS', DATABASE_QUERY:'SELECT', API_CALL:'GET'}[type];
  return {
    customerId:tenant, eventId:isPrivate ? 'private-'+tenant : 'evt-'+n, occurredAt:timestamp(k),
    userId:tenant+'-user-'+k%1000, resource:tenant+'-resource-'+k%31, sessionId:tenant+'-s-'+n,
    type, action, userAgent:tenant+'-client',
    query: type==='DATABASE_QUERY' ? "SELECT id FROM events WHERE marker='hide-this-literal'" : undefined
  };
}
export function post(tenant, body, remainingMs) {
  return fetch(endpoint, {method:'POST',headers:{'Content-Type':'application/json','X-Audit-Token':ingestionToken(tenant)},
    body, signal:AbortSignal.timeout(Math.min(30000, Math.ceil(remainingMs)))});
}
export function refusalKind(status, refusal) {
  let message = '';
  try { message = JSON.parse(refusal).message || ''; } catch { /* classify by HTTP status */ }
  // Backlog and tenant quota deliberately share the same public refusal.
  return message.startsWith('too many events') ? '429-event-capacity'
    : message.startsWith('too many requests are waiting') ? '503-in-flight'
    : message.startsWith('too many requests') ? '429-ip'
    : message.startsWith('the events could not be stored') ? '503-storage'
    : String(status);
}
// Respect Retry-After, with jitter so that refused senders do not return together.
export const retryDelay = response =>
  Math.max(1,Number(response?.headers.get('retry-after'))||1)*1000 + Math.random()*200;
