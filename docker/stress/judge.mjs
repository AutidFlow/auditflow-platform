// Which limits hold for which part of a measured run. No I/O, so tests need no
// stack. Times are in milliseconds since the load began.
import {affected, lossName, lossRule} from './losses.mjs';
import {highest, round, sum, within} from './percentiles.mjs';
import {FIRST_MINUTE_MS, RETRIES_FROM_MS} from './schedule.mjs';

// Until its queue is empty after a burst, the largest customer may be this far behind its schedule.
const BURST_BEHIND_MS = 30000;
// The limits for repeated attempts. They are working values that nobody has agreed to yet.
export const RETRY_PERCENT = {steady: 1, burst: 5, afterBurst: 1};
const LOAD = {steady: 'steady load', burst: 'the burst', afterBurst: 'steady load after the burst'};
export const LAST_ACCEPT_MS = 10000;

// The first moment after `from` at which nothing of one customer waited to be accepted.
export function emptiedAt(batches, from) {
  let empty = from;
  for (const b of [...batches].sort((a, b) => a.due - b.due)) {
    if (b.due > empty) break;
    empty = Math.max(empty, b.accepted ?? Infinity);
  }
  return empty;
}

// Whether something belongs to the burst. What the largest customer sends after it does too, until its queue is empty.
function inBurst(batches, largest, burstEndMs) {
  const empty = emptiedAt(batches.filter(b => b.customer === largest), burstEndMs);
  return item => item.phase === 'burst' || item.phase === 'afterBurst' && item.customer === largest && item.due < empty;
}

// Each part says which events and alerts belong to it and which limits they have.
// The first is the steady load. The limit for alerts is the same in all of them.
export function parts({limits, rules, lost, batches, largest, burstEndMs}) {
  const steady = item => item.phase === 'steady';
  const usual = () => limits;
  const relaxed = rules.loss === 'relaxed';
  const list = [{name: '', limits: usual, events: b => steady(b) && !(relaxed && lost.some(l => affected(l, b)))}];
  for (const loss of lost) {
    const during = item => steady(item) && affected(loss, item);
    // A few seconds of a loss would disappear in the 95% of a long steady load, so it is always judged by itself.
    list.push({name: `, while ${lossName(loss)} was lost`, limits: () => lossRule(rules.loss, limits), events: during, alerts: during});
  }
  if (!rules.qualification) return list;
  list.push({name: ', in the first minutes', alerts: a => a.phase === 'warmup' || a.due < FIRST_MINUTE_MS});
  if (batches.some(b => b.phase === 'burst')) {
    const during = inBurst(batches, largest, burstEndMs);
    const after = item => item.phase === 'afterBurst' && !during(item);
    list.push({name: ', in the burst', events: during, alerts: during,
      limits: customer => customer === largest ? {...limits, scheduleMs: Math.max(limits.scheduleMs, BURST_BEHIND_MS)} : limits},
    // The queue of the largest customer can last until the load ends. Then nothing of it is left for this part.
    {name: ', after the burst', limits: usual, events: after, alerts: after, canBeEmpty: customer => customer === largest});
  }
  return list;
}

// How much work the platform makes for its senders. A batch that a loss affected is left out.
export function retries(batches, lost, {largest, burstEndMs} = {}) {
  const customers = {}, missed = [], during = inBurst(batches, largest, burstEndMs);
  const counted = batches.filter(b => b.kind === 'ordinary' && b.due >= RETRIES_FROM_MS && b.phase !== 'warmup' && !lost.some(l => affected(l, b)));
  for (const [customer, own] of Map.groupBy(counted, b => b.customer)) {
    customers[customer] = {};
    for (const [part, list] of Map.groupBy(own, b => during(b) ? 'burst' : b.phase)) {
      // Rounded only for the result, so that a little too much stays too much.
      const repeated = 100 * sum(list.map(b => Math.max(0, b.attempts - 1))) / list.length, repeatedPercent = Math.round(100 * repeated) / 100;
      const slowestMs = round(highest(list.map(b => b.accepted === null ? 0 : b.accepted - b.attempted)));
      customers[customer][part] = {batches: list.length, repeatedPercent, slowestMs};
      if (!within(repeated, RETRY_PERCENT[part])) missed.push(`${customer}: ${repeatedPercent}% more attempts in ${LOAD[part]}, working value ${RETRY_PERCENT[part]}%`);
      if (!within(slowestMs, LAST_ACCEPT_MS)) missed.push(`${customer}: a batch was accepted ${slowestMs} ms after its first attempt, working value ${LAST_ACCEPT_MS} ms`);
    }
  }
  return {fromMs: RETRIES_FROM_MS, customers, missed};
}
