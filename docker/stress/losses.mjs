// Copies that a measured run loses on purpose: when, which rule holds meanwhile,
// and what such a loss explains. No I/O, so tests need no stack. Times are in
// milliseconds since the load began, unless a name says otherwise.
import {plus, round} from './percentiles.mjs';

// The agreed limits are judged for this long after a copy was lost.
export const LOSS_MS = 60000;
// Then the copy is back and has worked under load before the next one goes.
const RECOVERY_SECONDS = 60;
// Which limits hold while a copy is lost. The first is the default.
export const LOSS_RULES = ['strict', 'relaxed'];
// With the relaxed rule, search and the start of sending have this long. Everything else keeps its limit.
const RELAXED_MS = 30000;
// The runner needs a moment to reach the engine.
const PUNCTUAL_SECONDS = 5;
export const SERVICES = ['intake', 'enrichment', 'alerting', 'gateway'];

export const loses = (service, text) => new RegExp(`(^|\\s)${service}=`).test(text ?? '');
export const lossName = ({service, copy}) => `copy ${copy} of ${service}`;
const capital = text => text[0].toUpperCase() + text.slice(1);

// From a setting such as "intake=2@70 gateway=1@160": copy 2 of intake after 70 seconds of the load.
export function plannedLosses(text, {copies, lostSeconds, fromSeconds, toSeconds}) {
  const losses = text.trim().split(/\s+/).filter(Boolean).map(entry => {
    const [, service, copy, at] = /^([a-z]+)=([1-9])@(\d+)$/.exec(entry) ?? [];
    if (!SERVICES.includes(service)) throw Error(`LOSE takes ${SERVICES.join(', ')}, each with a copy and a second as in intake=2@70`);
    return {service, copy: Number(copy), atSeconds: Number(at)};
  }).sort((a, b) => a.atSeconds - b.atSeconds);
  const needed = lostSeconds + RECOVERY_SECONDS;
  if (losses.length && toSeconds - fromSeconds < needed) throw Error(`MEASURE_SECONDS must be at least ${needed} for the loss of a copy`);
  losses.forEach(({service, copy, atSeconds}, i) => {
    if (copies[service] < 2) throw Error(`${service.toUpperCase()}_COPIES must be at least 2 to lose one of them`);
    if (copy > copies[service]) throw Error(`LOSE names copy ${copy} of ${service}, which has ${copies[service]}`);
    if (atSeconds < fromSeconds || atSeconds + needed > toSeconds) {
      throw Error(`Each loss in LOSE must begin in ${fromSeconds}..${toSeconds - needed}, so that the copy returns within the scored time`);
    }
    if (i && atSeconds - losses[i - 1].atSeconds < needed) throw Error(`The losses in LOSE must be at least ${needed} seconds apart`);
  });
  return losses;
}

// The limits while a copy is lost.
export const lossRule = (rule, limits) => rule === 'strict' ? limits
  : {...limits, searchMs: Math.max(limits.searchMs, RELAXED_MS), scheduleMs: Math.max(limits.scheduleMs, RELAXED_MS)};

// What the runner did, compared with the plan. The times are those of the engine,
// which shares its clock with the loader. `askedMs` is just before the copy was killed. Its connections break
// a moment before the engine notes that it has ended, so nothing that a broken connection shows can be compared with `fromMs`.
export function happened(planned, lostSeconds, rows, startedAtMs) {
  // A text that is no time says as little as none.
  const time = text => Number.isNaN(Date.parse(text)) ? null : round(Date.parse(text) - startedAtMs);
  const lost = [], problems = [];
  planned.forEach((plan, i) => {
    const row = rows[i], name = lossName(plan);
    if (!row || row.service !== plan.service || row.copy !== plan.copy || time(row.killedAt) === null) {
      problems.push(`${capital(name)} was not lost as planned`);
      return;
    }
    const fromMs = time(row.killedAt), startedMs = time(row.startedAt), healthyMs = time(row.healthyAt);
    lost.push({service: plan.service, copy: plan.copy, askedMs: time(row.askedAt) ?? fromMs, fromMs, toMs: fromMs + LOSS_MS, startedMs, healthyMs});
    const late = round(fromMs / 1000 - plan.atSeconds), away = round(plus(startedMs, fromMs) / 1000);
    if (Math.abs(late) > PUNCTUAL_SECONDS) problems.push(`${capital(name)} was lost ${late} s after its time`);
    if (startedMs === null || healthyMs === null) problems.push(`${capital(name)} did not come back`);
    else if (Math.abs(away - lostSeconds) > PUNCTUAL_SECONDS) problems.push(`${capital(name)} was away for ${away} s instead of ${lostSeconds} s`);
  });
  return {lost, problems};
}

// Whether a loss can have delayed a batch or an alert: it was due during the
// loss, or it was due before and still under way when the copy went.
export function affected({fromMs, askedMs = fromMs, toMs}, item) {
  if (item.due >= toMs) return false;
  const under = at => at === null || at > askedMs;
  return item.due >= fromMs || (item.groups ? item.groups.some(g => under(g.stored)) : under(item.confirmed));
}

// A copy of intake can be lost after Kafka has a batch and before the sender has
// the answer. The next attempt then writes the batch once more. Each entry is a
// customer, its first event, the number of events and how often this can have happened.
export function unanswered(batches, lost) {
  const intake = lost.filter(l => l.service === 'intake');
  const repeated = [];
  let unexplained = 0;
  for (const b of batches) {
    const own = (b.unanswered ?? []).filter(([asked, ended, copy]) =>
      intake.some(l => copy === l.copy - 1 && ended >= l.askedMs && asked <= (l.healthyMs ?? Infinity)));
    unexplained += (b.unanswered?.length ?? 0) - own.length;
    if (own.length) repeated.push([b.customer, b.first, b.count, own.length]);
  }
  return {repeated, unexplained};
}
