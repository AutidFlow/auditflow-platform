// Turns alert rows and receipts into delivery times for each customer. No
// I/O, so tests need no stack. The result times are on the clock of the loader.
import {reliable} from './delivery.mjs';
import {clockError, plus, round, sum, waiting} from './percentiles.mjs';
import {EVENTS_PER_ALERT, MIN_ALERTS} from './schedule.mjs';

// The sender records a confirmation in a statement that may take this long.
const SETTLE_LIMIT_MS = 2000;
const STATES = {SENT: 'delivered', SUPPRESSED: 'suppressed', UNEXPLAINED: 'wronglySuppressed',
  FAILED: 'failed', PARTIAL: 'partial', PENDING: 'pending'};
const OUTCOMES = [...Object.values(STATES), 'notRecorded'];

function* exportsOf(batch) {
  if (batch.kind === 'private') {
    yield 'private-' + batch.customer;
    return;
  }
  const first = Math.ceil(batch.first / EVENTS_PER_ALERT) * EVENTS_PER_ALERT;
  for (let n = first; n < batch.first + batch.count; n += EVENTS_PER_ALERT) yield 'evt-' + n;
}

// Only a cooldown can suppress an alert. It starts with an alert that is not
// suppressed. One batch records all its alerts at the same time.
function checkSuppressed(rows, cooldownMs) {
  const suppressed = row => row.state === 'SUPPRESSED';
  for (const own of Map.groupBy(rows, row => row.customer).values()) {
    let quietUntil = -Infinity;
    for (const row of own.sort((a, b) => a.at - b.at || suppressed(a) - suppressed(b))) {
      if (!suppressed(row)) quietUntil = row.at + cooldownMs;
      else if (row.at >= quietUntil) row.state = 'UNEXPLAINED';
    }
  }
}

const count = (list, outcome) => list.filter(a => a.outcome === outcome).length;
const outcomes = list => Object.fromEntries(OUTCOMES.map(o => [o, count(list, o)]));

export function scoreDelivery({settings, joined, alerts, receipts, receiverClocks, toLoader}) {
  const {limitMs, cooldownSeconds, receivers} = settings.delivery;
  const kindOf = customer => receivers[customer] ?? 'healthy';
  const offset = (receiverClocks.before.offsetMs + receiverClocks.after.offsetMs) / 2;
  const error = clockError(receiverClocks);
  const [receiver, ...arrived] = receipts;
  const breaches = Object.entries(receiver.violations).map(([reason, n]) => `${n} requests: ${reason}`);
  if (receiver.forgotten) breaches.push(`The receiver did not remember ${receiver.forgotten} alerts`);

  // The receiver was read after the database, so it can know more.
  const readAt = alerts.find(([kind]) => kind === 'taken')[1];
  const before = receiverTime => receiverTime + offset <= readAt - error;
  const rows = new Map(), byId = new Map();
  for (const [kind, customer, eventId, id, state, attempts, recorded, settled] of alerts) {
    if (kind !== 'alert') continue;
    const row = {customer, state, attempts, at: recorded, recorded: toLoader(recorded), settled: settled === null ? null : toLoader(settled)};
    rows.set(customer + ' ' + eventId, row);
    byId.set(id, row);
  }
  checkSuppressed([...rows.values()], cooldownSeconds * 1000);
  for (const [customer, id, first, last, requests, confirmed, confirmations] of arrived) {
    const row = byId.get(id);
    if (kindOf(customer) === 'unapproved') breaches.push('An alert reached the unapproved customer ' + customer);
    if (!row) {
      if (before(first)) breaches.push(customer + ' received an alert that is not in the database');
      continue;
    }
    if (row.customer !== customer) breaches.push(`${customer} received an alert that belongs to another customer`);
    if (before(last) && confirmations > row.attempts) breaches.push(customer + ' confirmed an alert more often than it was sent');
    row.confirmed = confirmed === null ? null : toLoader(confirmed + offset);
    row.confirmations = confirmations;
    row.requests = requests;
  }

  // Every export of the schedule should have raised one alert.
  const expected = joined.flatMap(batch => [...exportsOf(batch)].map(eventId => {
    const row = rows.get(batch.customer + ' ' + eventId);
    rows.delete(batch.customer + ' ' + eventId);
    const outcome = row ? STATES[row.state] : 'notRecorded';
    if (!outcome) throw Error('The database holds an unknown delivery state');
    const {customer, phase, attempted, due} = batch;
    return {confirmed: null, confirmations: 0, requests: 0, attempts: 0, recorded: null, settled: null, ...row, customer, phase, attempted, due, outcome};
  }));
  if (rows.size) throw Error('The database holds alerts that no sent event explains');

  const check = {compared: 0, contradicted: 0, settledLate: 0, maxMsAfterConfirmation: null};
  for (const a of expected) {
    if (!['delivered', 'partial'].includes(a.outcome)) continue;
    if (kindOf(a.customer) === 'unapproved') {
      breaches.push('The database says that an alert reached the unapproved customer ' + a.customer);
    } else if (a.confirmed === null) {
      // A partly delivered alert was confirmed on the one channel that is approved.
      breaches.push(a.customer + ' has a delivered alert without a confirmation of its receiver');
    } else if (a.confirmations === 1) {
      const behind = a.settled - a.confirmed;
      check.compared++;
      check.maxMsAfterConfirmation = Math.max(check.maxMsAfterConfirmation ?? -Infinity, round(behind));
      if (behind < -error) check.contradicted++;
      else if (behind > SETTLE_LIMIT_MS + error) check.settledLate++;
    }
  }

  const required = list => list.filter(a => a.outcome !== 'suppressed' && kindOf(a.customer) !== 'unapproved');
  function measure(list) {
    // Partly delivered, given up or still waiting. All of them are slower than any delivered alert.
    const own = required(list).map(a => ({...a, confirmed: a.outcome === 'delivered' ? a.confirmed : null}));
    const from = start => waiting(own.map(a => [plus(a.confirmed, a[start]), 1]));
    return {required: own.length, delivered: {fromFirstAttempt: from('attempted'), fromSchedule: from('due')},
      recordedToConfirmed: from('recorded')};
  }

  const missed = [], unfit = [], customers = {};
  const byCustomer = Map.groupBy(expected, a => a.customer);
  for (const [customer, own] of byCustomer) {
    const receiver = kindOf(customer);
    const phases = Object.fromEntries([...Map.groupBy(own, a => a.phase)].map(([phase, list]) => [phase, measure(list)]));
    customers[customer] = {receiver, alerts: own.length, ...outcomes(own),
      // What arrived at the receiver, whatever it answered.
      requests: sum(own.map(a => a.requests)),
      deliveredAgain: own.filter(a => a.confirmations > 1).length,
      // A receiver can confirm just before the sender gives up on the answer.
      confirmedNotRecorded: own.filter(a => a.confirmed !== null && ['pending', 'failed'].includes(a.outcome)).length,
      mostAttempts: own.reduce((most, a) => Math.max(most, a.attempts), 0), ...phases};
    if (receiver !== 'healthy') continue;
    const scored = phases.steady?.required ?? 0;
    if (scored < MIN_ALERTS) unfit.push(`${customer} had ${scored} required alerts in the scored time, ${MIN_ALERTS} are needed`);
    const p95 = phases.steady?.delivered.fromFirstAttempt.p95 ?? null;
    if (scored && (p95 === null || p95 > limitMs)) {
      missed.push(`${customer}: 95% of required alerts delivered ${p95 === null ? 'never' : `within ${p95} ms`}, limit ${limitMs} ms`);
    }
  }
  const group = test => {
    const list = expected.filter(a => test(kindOf(a.customer)));
    return {alerts: list.length, required: required(list).length, ...outcomes(list)};
  };
  const healthy = group(kind => kind === 'healthy');
  const undelivered = healthy.required - healthy.delivered;
  if (undelivered) missed.push(`${undelivered} required alerts were not delivered to a healthy receiver`);
  const unexplained = count(expected, 'wronglySuppressed');
  if (unexplained) missed.push(`${unexplained} alerts were suppressed without a cooldown that explains it`);
  if (check.contradicted) unfit.push(`${check.contradicted} deliveries were recorded before the receiver confirmed them`);
  if (!(error <= settings.limits.clockMs)) unfit.push(`The clocks of receivers and database can differ by ${round(error)} ms more at the end than at the start`);

  // The run waits for these. An unreliable receiver can keep its alerts waiting for the whole retry time.
  const waitsFor = expected.filter(a => a.outcome === 'notRecorded' || a.outcome === 'pending' && reliable(kindOf(a.customer)));
  const faulty = group(kind => !['healthy', 'unapproved'].includes(kind));
  return {
    missed, unfit, breaches, waiting: waitsFor.length,
    arrivals: expected.filter(a => a.confirmed !== null && reliable(kindOf(a.customer))).map(a => a.confirmed),
    result: {limitMs, healthy, faulty, unapproved: group(kind => kind === 'unapproved'), waiting: waitsFor.length,
      check, breaches: [...new Set(breaches)], receiverClocks, customers}
  };
}
