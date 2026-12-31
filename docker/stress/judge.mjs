// Which limits hold for which part of a measured run. No I/O, so tests need no
// stack. Times are in milliseconds since the load began.
import {affected, lossName, lossRule} from './losses.mjs';
import {highest, round, sum} from './percentiles.mjs';
import {FIRST_MINUTE_MS} from './schedule.mjs';

// Until its queue is empty after a burst, the largest customer may be this far behind its schedule.
const BURST_BEHIND_MS = 30000;
// Repeated attempts count from here on. The percentages and the last value are working values that nobody has agreed to yet.
const RETRIES_FROM_MS = 120000;
const RETRY_PERCENT = {steady: 1, burst: 5};
const LAST_ACCEPT_MS = 10000;

// The first moment after `from` at which nothing of one customer waited to be accepted.
export function emptiedAt(batches, from) {
  let empty = from;
  for (const b of [...batches].sort((a, b) => a.due - b.due)) {
    if (b.due > empty) break;
    empty = Math.max(empty, b.accepted ?? Infinity);
  }
  return empty;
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
    const empty = emptiedAt(batches.filter(b => b.customer === largest), burstEndMs);
    const during = item => item.phase === 'burst' || item.phase === 'afterBurst' && item.customer === largest && item.due < empty;
    const after = item => item.phase === 'afterBurst' && !during(item);
    list.push({name: ', in the burst', events: during, alerts: during,
      limits: customer => customer === largest ? {...limits, scheduleMs: Math.max(limits.scheduleMs, BURST_BEHIND_MS)} : limits},
    {name: ', after the burst', limits: usual, events: after, alerts: after});
  }
  return list;
}

// How much work the platform makes for its senders. A batch that a loss affected is left out.
export function retries(batches, lost) {
  const customers = {}, missed = [];
  const counted = batches.filter(b => b.kind === 'ordinary' && b.due >= RETRIES_FROM_MS && b.phase !== 'warmup' && !lost.some(l => affected(l, b)));
  for (const [customer, own] of Map.groupBy(counted, b => b.customer)) {
    customers[customer] = {};
    for (const [part, list] of Map.groupBy(own, b => b.phase === 'steady' ? 'steady' : 'burst')) {
      const repeatedPercent = Math.round(1000 * sum(list.map(b => Math.max(0, b.attempts - 1))) / list.length) / 10;
      const slowestMs = round(highest(list.map(b => b.accepted === null ? 0 : b.accepted - b.attempted)));
      customers[customer][part] = {batches: list.length, repeatedPercent, slowestMs};
      if (repeatedPercent > RETRY_PERCENT[part]) {
        missed.push(`${customer}: ${repeatedPercent}% more attempts in ${part === 'steady' ? 'steady load' : 'the burst and after it'}, working value ${RETRY_PERCENT[part]}%`);
      }
      if (slowestMs > LAST_ACCEPT_MS) missed.push(`${customer}: a batch was accepted ${slowestMs} ms after its first attempt, working value ${LAST_ACCEPT_MS} ms`);
    }
  }
  return {fromMs: RETRIES_FROM_MS, customers, missed};
}
