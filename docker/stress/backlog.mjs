// What waits in each queue at one moment, and when each queue has drained.
// Taken from the records of batches and alerts, which are more exact than the
// samples. No I/O, so tests need no stack. Times are in milliseconds.
import {highest, round} from './percentiles.mjs';

// Some events are always under way. One that waits longer than this in one queue is a backlog.
export const BACKLOG_MS = 2000;
export const EVENT_QUEUES = {unaccepted: 'Events to be accepted', unstored: 'Events to be stored', unpublished: 'Events to be published'};
export const ALERT_QUEUES = {unrecorded: 'Alerts to be recorded', undelivered: 'Alerts to be delivered'};

const own = b => ({customer: b.customer, due: b.due});

// The alerting service can only begin with an alert once its event is published.
const alertStays = alerts => ({
  unrecorded: alerts.filter(a => a.published !== null)
    .map(a => ({...own(a), enter: a.published, leave: a.recorded, count: 1})),
  undelivered: alerts.filter(a => a.awaited).map(a => ({...own(a), enter: a.recorded, leave: a.confirmed, count: 1}))
});

// When events entered and left each queue. Null means that they never left.
// An event that never reached a queue is still in the one before it. Without
// delivery there are no records of alerts, so their queues are left out.
function stays(batches, alerts) {
  const accepted = batches.filter(b => b.accepted !== null);
  return {
    unaccepted: batches.map(b => ({...own(b), enter: b.due, leave: b.accepted, count: b.count})),
    unstored: accepted.flatMap(b => b.groups.map(g => ({...own(b), enter: b.accepted, leave: g.stored, count: g.count}))),
    unpublished: accepted.flatMap(b => b.groups.filter(g => g.stored !== null)
      .map(g => ({...own(b), enter: g.stored, leave: g.published, count: g.count}))),
    ...alerts && alertStays(alerts)
  };
}

function waitingAt(list, time) {
  let count = 0, since = time;
  for (const s of list) {
    if (s.enter >= time || s.leave !== null && s.leave <= time) continue;
    count += s.count;
    since = Math.min(since, s.enter);
  }
  return {count, oldestMs: round(time - since)};
}

// The most alerts in each of their queues at any of these times, and the oldest.
export function peaks(alerts, times) {
  return Object.fromEntries(Object.entries(alertStays(alerts)).map(([queue, list]) => {
    const seen = times.map(time => waitingAt(list, time));
    return [queue, {most: highest(seen.map(w => w.count)), oldestMs: highest(seen.map(w => w.oldestMs))}];
  }));
}

// The state of one customer when scoring begins. It explains scored times that
// come from the load before.
export function atStart(batches, alerts, start) {
  const queues = stays(batches, alerts);
  const waiting = Object.fromEntries(Object.entries(queues).map(([queue, list]) => [queue, waitingAt(list, start)]));
  const unsent = batches.filter(b => b.due < start && (b.attempted === null || b.attempted > start));
  const behindScheduleMs = round(unsent.reduce((most, b) => Math.max(most, start - b.due), 0));
  const before = Object.values(queues).flat().filter(s => s.due < start);
  return {
    backlog: behindScheduleMs > BACKLOG_MS || Object.values(waiting).some(w => w.oldestMs > BACKLOG_MS),
    behindScheduleMs,
    // When everything that was due before had passed all queues.
    clearedAfterMs: before.some(s => s.leave === null) ? null : Math.max(0, round(highest(before.map(s => s.leave)) - start)),
    ...waiting
  };
}

// How long after a moment each queue still held work from before it. If the load
// goes on, later work that waited long belongs to the same backlog.
export function drained(batches, alerts, from) {
  return Object.fromEntries(Object.entries(stays(batches, alerts)).map(([queue, list]) => {
    const last = {afterMs: 0, customer: null};
    for (const s of list) {
      if (s.leave === null) return [queue, {afterMs: null, customer: s.customer}];
      const after = round(s.leave - from);
      if ((s.due < from || s.leave - s.enter > BACKLOG_MS) && after > last.afterMs) Object.assign(last, {afterMs: after, customer: s.customer});
    }
    return [queue, last];
  }));
}
