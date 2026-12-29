// The synthetic events, and how both load profiles submit them.
import {renameSync, writeFileSync} from 'node:fs';
import {intakes, share} from './copies.mjs';
import {ingestionToken, timestamp} from './fixture.mjs';

const turns = share(intakes.length);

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
// Without a copy, the copies take turns.
export function post(tenant, body, remainingMs, copy = turns.next()) {
  return fetch(intakes[copy] + '/batch', {method:'POST',headers:{'Content-Type':'application/json','X-Audit-Token':ingestionToken(tenant)},
    body, signal:AbortSignal.timeout(Math.min(30000, Math.ceil(remainingMs)))});
}
