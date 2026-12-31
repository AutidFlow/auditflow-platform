import {setTimeout as sleep} from 'node:timers/promises';
import {loses} from './losses.mjs';

// The copies of a service that the loader sends to. The name of a service leads
// to any of its copies, and an open connection stays with one of them. To know
// the share of each copy, the loader calls every copy by the name of its container.
export function hosts(service, copies, project) {
  if (copies === 1) return [service];
  if (!project) throw Error('Several copies need PROJECT, which is part of their names');
  return Array.from({length: copies}, (_, i) => `${project}-${service}-${i + 1}`);
}

// Takes the copies in turn and counts the useful answers of each. A copy that
// only refuses or fails does no work, although the next one hides that.
export function share(copies) {
  let turn = 0;
  const counts = Array(copies).fill(0);
  return {counts, next: () => turn++ % copies, answered: (copy, status) => { if (status !== 429 && status < 500) counts[copy]++; }};
}

const CHECK_MS = 1000;
const CHECK_LIMIT_MS = 2000;
// Two in a row decide, as they do by default at common load balancers.
const DECIDES = 2;
// A request can break this long before two failures have shown that its copy is gone.
const NOTICED_MS = 10000;

// The copies behind a load balancer. One that fails twice in a row gets nothing more
// until two health checks in a row succeed. Every change is kept for the result.
// Without `balanced` all of them stay in service, so that a failure stays visible.
export function pool(copies, {balanced = false, clock = Date.now} = {}) {
  const turns = share(copies);
  const state = Array.from({length: copies}, () => ({inService: true, bad: 0, good: 0}));
  const changes = [];
  function change(copy, inService) {
    state[copy].inService = inService;
    changes.push({copy, inService, at: clock()});
  }
  function failed(copy) {
    const own = state[copy];
    own.good = 0;
    if (balanced && ++own.bad >= DECIDES && own.inService) change(copy, false);
  }
  // The wanted copy, or the next one that is in service. If none is, a request has nothing to lose.
  function pick(wanted) {
    for (let i = 0; i < copies; i++) if (state[(wanted + i) % copies].inService) return (wanted + i) % copies;
    return wanted % copies;
  }
  return {
    counts: turns.counts, changes, pick, failed,
    next: () => pick(turns.next()),
    // Any answer shows that the copy is there, also a refusal.
    answered(copy, status) { state[copy].bad = 0; turns.answered(copy, status); },
    checked(copy, healthy) {
      if (!healthy) return failed(copy);
      state[copy].bad = 0;
      if (!state[copy].inService && ++state[copy].good >= DECIDES) change(copy, true);
    },
    inService: () => state.filter(s => s.inService).length || copies
  };
}

// Asks every copy for its health while the load goes on.
export const watch = (copies, addresses, running) => Promise.all(addresses.map(async (address, copy) => {
  while (running()) {
    let healthy = false;
    try {
      const response = await fetch(new URL('/actuator/health/readiness', address), {signal: AbortSignal.timeout(CHECK_LIMIT_MS)});
      await response.arrayBuffer();
      healthy = response.ok;
    } catch { /* gone or too slow */ }
    copies.checked(copy, healthy);
    await sleep(CHECK_MS);
  }
}));

// Whether a request without an answer belongs to a copy that was taken out of service soon after or was already out.
export function explained(changes, {copy, from, to}) {
  const own = changes.filter(c => c.copy === copy);
  return own.some((c, i) => !c.inService && to >= c.at - NOTICED_MS && from <= (own[i + 1]?.at ?? Infinity));
}

// Only a measured run sets these. Every other run has one copy.
const {INTAKE_COPIES, GATEWAY_COPIES, PROJECT, LOSE} = process.env;
export const balanced = service => loses(service, LOSE);
export const intakes = hosts('ingestion-service', Number(INTAKE_COPIES || 1), PROJECT).map(host => `http://${host}:8081/api/v1/events`);
export const gateways = hosts('api-gateway-service', Number(GATEWAY_COPIES || 1), PROJECT).map(host => `http://${host}:8080/api/v1`);
