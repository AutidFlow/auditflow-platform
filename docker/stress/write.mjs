import assert from 'node:assert/strict';
import {renameSync, writeFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {ingestionToken, tenants, countFor, timestamp, totalEvents} from './fixture.mjs';

const endpoint = 'http://ingestion-service:8081/api/v1/events/batch';
const started = Date.now();
const latencies = [];
const responses = {};
const finished = new Map();
const retries = Object.fromEntries(tenants.map(t => [t, {maxConsecutive:0, delayMs:0, reasons:{}}]));
let accepted = 0;
let replayed = 0;
function snapshot() {
  const tmp = '/tmp/intake-' + process.pid + '.tmp';
  writeFileSync(tmp, JSON.stringify({accepted,replayed,seconds:(Date.now()-started)/1000}), {mode:0o600});
  renameSync(tmp, '/tmp/intake.json');
}
function event(tenant,n) {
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
function post(tenant, body, remainingMs) {
  return fetch(endpoint, {method:'POST',headers:{'Content-Type':'application/json','X-Audit-Token':ingestionToken(tenant)},
    body, signal:AbortSignal.timeout(Math.min(30000, Math.ceil(remainingMs)))});
}

// Reserve at most half of the default 200 requests/s for mixed batches.
// All workers and retries share the same address, budget and server limits.
let nextMixed = 0;
async function paceMixed() {
  const now = performance.now();
  const slot = Math.max(now, nextMixed);
  nextMixed = slot + 10;
  if (slot > now) await sleep(Math.ceil(slot - now));
}

async function send(tenant, events, kind='ordinary') {
  const body = JSON.stringify(events);
  const deadline = performance.now() + 120000;
  const retry = retries[tenant];
  for (let attempt=0; ; attempt++) {
    if (kind==='mixed') await paceMixed();
    const remaining = deadline - performance.now();
    if (remaining <= 0) break;
    const start=Date.now();
    const response=await post(tenant,body,remaining);
    if (kind!=='mixed') responses[response.status]=(responses[response.status]||0)+1;
    if ([429,503].includes(response.status)) {
      const refusal = await response.text();
      assert.ok(!/load-\d+|must-never-appear/.test(refusal),'customer marker in retry response');
      let message = '';
      try { message = JSON.parse(refusal).message || ''; } catch { /* classify by HTTP status */ }
      // Backlog and tenant quota deliberately share the same public refusal.
      const reason = message.startsWith('too many events') ? '429-event-capacity'
        : message.startsWith('too many requests are waiting') ? '503-in-flight'
        : message.startsWith('too many requests') ? '429-ip'
        : message.startsWith('the events could not be stored') ? '503-storage'
        : String(response.status);
      retry.reasons[reason] = (retry.reasons[reason] || 0) + 1;
      retry.maxConsecutive = Math.max(retry.maxConsecutive,attempt+1);
      const seconds = Math.max(1,Number(response.headers.get('retry-after'))||1);
      const before = performance.now();
      const delay = seconds*1000 + Math.random()*200;
      const budget = deadline - before;
      if (budget <= 0) break;
      await sleep(Math.ceil(Math.min(budget,delay)));
      retry.delayMs += Math.round(performance.now()-before);
      if (delay >= budget) break;
      continue;
    }
    if (kind==='mixed') {
      assert.equal(response.status,403,'mixed-tenant batch accepted by '+tenant);
      const error=await response.json();
      assert.equal(error.error,'forbidden',
        'unexpected write refusal reason');
      assert.ok(!/load-\d+|must-never-appear/.test(JSON.stringify(error)),'marker in write refusal');
      return;
    }
    assert.equal(response.status,200,'unexpected batch response '+response.status);
    const receipt=await response.json();
    assert.ok(!/load-\d+|must-never-appear/.test(JSON.stringify(receipt)),'unexpected customer marker in receipt');
    assert.equal(receipt.accepted,events.length,tenant+' did not accept the whole batch');
    assert.deepEqual(receipt.rejected,[]);
    latencies.push(Date.now()-start);
    if (kind==='replay') replayed+=events.length; else accepted+=events.length;
    return;
  }
  throw Error(tenant+' exceeded 120s batch retry deadline');
}
function progress() {
  const sorted = [...latencies].sort((a,b)=>a-b);
  const pct = p => sorted[Math.floor((sorted.length-1)*p)];
  const seconds = (Date.now()-started)/1000;
  console.log(JSON.stringify({seconds,accepted,replayed,eventsPerSecond:Math.round(accepted/seconds),responses,
    successMs:{p50:pct(.50),p95:pct(.95),p99:pct(.99),max:sorted.at(-1)},finished:finished.size}));
}
async function run(tenant) {
  await send(tenant,[event(tenant,-1)]);
  for(let offset=0; offset<countFor(tenant); offset+=500) {
    const rows=Array.from({length:Math.min(500,countFor(tenant)-offset)},(_,i)=>event(tenant,offset+i));
    await send(tenant,rows);
    if (offset===0) await send(tenant,rows,'replay');
  }
  finished.set(tenant,(Date.now()-started)/1000);
}
// Each pass gives every caller a different target. No pair is repeated
// and no caller has to wait for another customer's entire set of checks.
function* directedPairs() {
  for (let distance=1; distance<tenants.length; distance++) {
    for (let i=0; i<tenants.length; i++) {
      yield [tenants[i], tenants[(i + distance) % tenants.length]];
    }
  }
}
async function pairs() {
  let checked=0;
  const pending=directedPairs();
  async function worker() {
    for (const [tenant,foreign] of pending) {
      // Both entries are valid in isolation. Even the leading own event
      // must be absent from the Kafka offsets, database and evidence.
      const mixed=[tenant,foreign].map((t,i)=>({...event(t,1),eventId:'must-never-appear-'+i}));
      await send(tenant,mixed,'mixed');
      checked++;
    }
  }
  // A slow response or Retry-After pauses just one worker.
  await Promise.all(Array.from({length:4},worker));
  assert.equal(checked,tenants.length*(tenants.length-1));
  console.log(checked+' mixed-customer batches refused');
}

if (process.argv[2]==='pairs') {
  // Also available as a separate check during sustained intake.
  await pairs();
} else {
  snapshot();
  const heartbeat=setInterval(snapshot,1000);
  const interval=setInterval(progress,10000);
  try {
    await Promise.all([pairs(),...tenants.map(run)]);
    assert.equal(accepted,totalEvents);
    assert.equal(replayed,tenants.length*500);
    progress();
    console.log('seconds to acknowledge by customer',JSON.stringify(Object.fromEntries(finished)));
  } finally {
    clearInterval(interval);
    clearInterval(heartbeat);
    snapshot();
    console.log(JSON.stringify({retriesByCustomer:retries}));
  }
}
