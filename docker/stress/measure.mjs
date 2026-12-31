// Open arrivals: each customer has a fixed schedule and one sender that drains
// it in order. A slow or refused batch delays that customer's later batches,
// never the schedule. Every batch leaves one record, whatever became of it.
import {readFileSync, writeFileSync} from 'node:fs';
import {availableParallelism} from 'node:os';
import {setTimeout as sleep} from 'node:timers/promises';
import {now} from './clock.mjs';
import {balanced, gateways, intakes, pool, watch} from './copies.mjs';
import {openDisk, readDisk} from './disk.mjs';
import {countFor, tenants, token} from './fixture.mjs';
import {event, post, saveReceipts} from './intake.mjs';
import {isRefusal, refusalKind, retryDelay} from './refusal.mjs';
import {copyFor, plan, settings} from './schedule.mjs';

const s = settings(process.env);
const p = plan(s);
if (intakes.length !== s.copies.intake || gateways.length !== s.copies.gateway) throw Error('Addresses and copies differ');
if (countFor(tenants[0]) !== p.largest || countFor(tenants[1]) !== p.perTenant) throw Error('Fixture and schedule differ');

const startedAtMs = now() + 1000;
const at = () => now() - startedAtMs;
const deadline = p.endMs + s.drainSeconds * 1000;
const until = async time => { const wait = time - at(); if (wait > 0) await sleep(Math.ceil(wait)); };
const receipts = {accepted: 0, replayed: 0};
const batches = [];
const latest = new Map();
const violations = [];
const failureKind = error => error.name === 'TimeoutError' ? 'timeout' : 'connection';
let sending = tenants.length;
// Only a service that loses a copy on purpose has a balancer that takes copies out of service.
const atIntake = pool(intakes.length, {balanced: balanced('intake'), clock: at});
const atGateway = pool(gateways.length, {balanced: balanced('gateway'), clock: at});

async function send(tenant, record, planned) {
  const body = JSON.stringify(Array.from({length: record.count}, (_, i) => event(tenant, record.first + i)));
  while (at() < deadline) {
    await until(planned);
    if (at() >= deadline) return;
    const attempted = at();
    // What the loader adds itself. A wait for the platform is not part of it.
    record.ownDelay += Math.max(0, attempted - planned);
    record.attempted ??= attempted;
    let response, text, receipt, kind;
    // The next attempt goes to the next copy, as behind a load balancer.
    const copy = atIntake.pick(record.wanted + record.attempts);
    record.copy ??= copy;
    record.attempts++;
    record.tried[copy]++;
    try {
      response = await post(tenant, body, deadline - attempted, copy);
      text = await response.text();
      if (response.status === 200) receipt = JSON.parse(text);
    } catch (error) {
      kind = failureKind(error);
    }
    const answered = at();
    if (text === undefined) {
      atIntake.failed(copy);
      // Kafka may have the batch all the same.
      record.unanswered.push([attempted, answered, copy]);
    } else {
      record.answered[copy]++;
      atIntake.answered(copy, response.status);
      if (/load-\d+|must-never-appear/.test(text)) violations.push('customer marker in an intake response');
      if (response.status === 200) {
        if (receipt?.accepted === record.count && !receipt.rejected.length) {
          record.accepted = answered;
          record.acceptedBy = copy;
          receipts[record.kind === 'replay' ? 'replayed' : 'accepted'] += record.count;
          return;
        }
        violations.push(tenant + ' did not accept the whole batch');
        kind = 'partly-rejected';
      } else {
        if (!isRefusal(response.status)) violations.push('unexpected intake status ' + response.status);
        kind = refusalKind(response.status, text);
      }
    }
    record.refusals[kind] = (record.refusals[kind] ?? 0) + 1;
    planned = answered + retryDelay(response);
  }
}

async function run(tenant, customer) {
  // Record everything that is due first. What is never sent is listed too.
  const own = [...p.sends(customer)].map(({kind, first, count, due}, n) => ({customer: tenant, kind, first, count, due,
    phase: p.phase(due), attempted: null, accepted: null, attempts: 0, refusals: {}, ownDelay: 0,
    // The copy whose turn it is, the one that got the first attempt, and how often each copy was tried and answered.
    wanted: copyFor(customer, n, intakes.length), copy: null, tried: intakes.map(() => 0), answered: intakes.map(() => 0),
    unanswered: [], acceptedBy: null}));
  for (const record of own) batches.push(record);
  let free = 0;
  for (const record of own) {
    await until(record.due);
    await send(tenant, record, Math.max(record.due, free));
    free = at();
    if (record.accepted === null) break;
    if (record.kind === 'ordinary') latest.set(tenant, record);
  }
  sending--;
}

// A few look-ups through the gateway check the commit times that the result
// uses. They stay far below the request limit that they share with the live reader.
// Every request is kept with its times, its answer and the copy that gave it, so
// that a contradiction can be explained later. Nothing from the answer itself is kept.
const lookups = [];
async function lookUp() {
  const order = [tenants[0], tenants.at(-1), ...tenants.slice(1, -1)];
  const headers = new Map(order.map(t => [t, {Authorization: 'Bearer ' + token(t)}]));
  for (let i = 0; sending; i++) {
    await sleep(1500);
    // Start with a batch that was just accepted, to see it missing first.
    const tenant = order[i % order.length];
    latest.delete(tenant);
    const patience = at() + 5000;
    while (sending && !latest.has(tenant) && at() < patience) await sleep(20);
    const batch = latest.get(tenant);
    if (!batch) continue;
    const found = {customer: tenant, first: batch.first, started: at(), lastMissing: null, found: null, ended: null, errors: {}, asked: []};
    lookups.push(found);
    const giveUp = at() + 20000;
    for (let asks = 0; at() < Math.min(giveUp, deadline); asks++) {
      const asked = at();
      const copy = atGateway.next();
      let kind, text;
      try {
        const response = await fetch(gateways[copy] + '/audit-logs/evt-' + (batch.first + batch.count - 1),
          {headers: headers.get(tenant), signal: AbortSignal.timeout(10000)});
        text = await response.text();
        kind = response.status;
        atGateway.answered(copy, response.status);
      } catch (error) {
        kind = failureKind(error);
        atGateway.failed(copy);
      }
      found.ended = at();
      found.asked.push([asked, found.ended, kind, copy]);
      if (kind === 200) {
        found.found = found.ended;
        if (text.match(/load-\d+/g)?.some(id => id !== tenant)) violations.push('foreign marker in a look-up');
        break;
      }
      if (kind === 404) found.lastMissing = asked;
      else found.errors[kind] = (found.errors[kind] ?? 0) + 1;
      await sleep(asks < 10 ? 100 : 500);
    }
  }
}

// The kernel counts the time of all processors of the engine, not of this container.
// The same holds for the disk below the evidence volume, which holds all volumes.
const machine = {cpus: availableParallelism(), disk: openDisk('/data'), samples: []};
function processorTimes() {
  const [user, nice, system, idle, wait, irq, soft, stolen] =
    readFileSync('/proc/stat', 'utf8').split('\n')[0].trim().split(/\s+/).slice(1).map(Number);
  const busy = user + nice + system + irq + soft;
  return {busy, stolen, total: busy + idle + wait + stolen};
}
let before = processorTimes();
const sampler = setInterval(() => {
  const times = processorTimes();
  const share = field => 100 * (times[field] - before[field]) / Math.max(1, times.total - before.total);
  machine.samples.push({at: at(), busy: share('busy'), stolen: share('stolen'), disk: readDisk(machine.disk)});
  before = times;
}, 2000);

const snapshot = () => saveReceipts({...receipts, seconds: Math.max(0, at()) / 1000});
// The runner takes the deadline and the time of a pause from here.
writeFileSync('/tmp/started.json', JSON.stringify({startedAtMs, deadlineMs: startedAtMs + deadline}), {mode: 0o600});
snapshot();
const heartbeat = setInterval(snapshot, 1000);
const progress = setInterval(() => console.log(JSON.stringify({seconds: Math.round(at() / 1000), ...receipts,
  behindSchedule: batches.filter(b => b.due <= at() && b.accepted === null).length})), 10000);
await Promise.all([lookUp(), ...tenants.map(run),
  ...[['intake', atIntake, intakes], ['gateway', atGateway, gateways]].filter(([service]) => balanced(service))
    .map(([, copies, addresses]) => watch(copies, addresses, () => sending))]);
[sampler, heartbeat, progress].forEach(clearInterval);
snapshot();
writeFileSync('/tmp/run.json', JSON.stringify({startedAtMs, endMs: p.endMs, batches, lookups, lookupsByGateway: atGateway.counts,
  service: {intake: atIntake.changes, gateway: atGateway.changes}, machine}), {mode: 0o600});
console.log(`Accepted ${receipts.accepted} events and ${receipts.replayed} repeats in ${(at() / 1000).toFixed(1)} s.`);
if (violations.length) {
  console.error('Intake or isolation check failed:', [...new Set(violations)].join(', '));
  process.exit(1);
}
