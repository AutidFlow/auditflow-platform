// Burst against actual protected routes. Runs after ingestion and the final read checks.
import assert from 'node:assert/strict';
import {setTimeout as sleep} from 'node:timers/promises';
import {gateways,share} from './copies.mjs';
import {token,tenants,perTenant,from,timestamp} from './fixture.mjs';

// Several copies take turns and share their limits, so no more requests are admitted.
const turns=share(gateways.length);
const credentials=new Map(tenants.map(t=>[t,token(t,['customer-analysts'])]));
async function preview(tenant) {
  const endpoint='/alert-rules/dry-run?'+new URLSearchParams({from,to:timestamp(50000)});
  const start=Date.now();
  const response=await fetch(gateways[turns.next()]+endpoint,{method:'POST',body:'{}',headers:{
    'Content-Type':'application/json', Authorization:'Bearer '+credentials.get(tenant)
  },signal:AbortSignal.timeout(60000)});
  const text=await response.text();
  assert.ok([...text.matchAll(/load-\d+/g)].every(m=>m[0]===tenant),'foreign marker in dry run');
  if (response.status===429) return {status:429, reason:JSON.parse(text).message};
  assert.equal(response.status,200,'unexpected response for '+tenant);
  const result=JSON.parse(text);
  assert.equal(result.scanned,50000);
  assert.equal(result.matched,50000);
  assert.equal(result.complete,false);
  assert.ok(result.sample.every(row=>row.userId.startsWith(tenant+'-') &&
    row.sessionId.startsWith(tenant+'-') && row.resource.startsWith(tenant+'-')), 'foreign preview rows');
  assert.deepEqual(result.sample.map(r=>r.eventId),['evt-49999','evt-49998','evt-49997','evt-49996','evt-49995']);
  return {status:200,elapsed:Date.now()-start};
}
if (perTenant < 50000) {
  console.log('Partial dry-run check needs 50000 events per customer. Skipped for small rehearsal.');
} else {
  // One private sentinel at the oldest timestamp plus 50,000 ordinary events.
  // Three simultaneous expensive requests fit in all copies together, and each customer gets only one dry run.
  // Balance the roster across bursts of at most 40, avoiding a small final
  // group that would fit entirely within the three available work slots.
  const groups=Math.ceil(tenants.length/40);
  const bursts=Array.from({length:groups},(_,i)=>tenants.filter((_,j)=>j%groups===i));
  for (const burst of [...bursts,Array(8).fill(tenants[0])]) {
    // Refill at 20/s between groups so a 429 tests expensive-work limits.
    await sleep(2200);
    const results=await Promise.all(burst.map(preview));
    const admitted=results.filter(x=>x.status===200);
    const refused=results.filter(x=>x.status===429);
    // The rate limit has another text. Which of the two limits on large requests it was, no customer learns.
    assert.ok(refused.every(x=>x.reason.startsWith('too many large requests')), 'unexpected source of throttling');
    console.log(JSON.stringify({clients:burst.length,customers:new Set(burst).size,
      completed:admitted.length,limited:refused.length,successMs:admitted.map(r=>r.elapsed)}));
    assert.ok(admitted.length>0 && refused.length>0,'expected both progress and throttling');
    await sleep(100);
    assert.equal((await preview(burst[0])).status,200,'work capacity was not released');
  }
}
