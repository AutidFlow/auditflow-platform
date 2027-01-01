// A run must not pass although something was missed, lost or not checked. Every line of the
// qualification starts from a sound run here, and each case breaks one thing in its records.
import assert from 'node:assert/strict';
import test from 'node:test';
import {counted, coverage, editor, fields, jsonLines, LIST, nothing, printed, reported, withoutValues} from './breaks.mjs';
import {reliable} from './delivery.mjs';
import {LOSS_RULES} from './losses.mjs';
import {exitCode, score} from './score.mjs';
import {customerName} from './schedule.mjs';
import {DATABASE, PROJECT, records, RECEIVER, START} from './sound.mjs';

const LINES = LIST.filter(line => !line.env.COLLECTOR);
const HANGING = LINES.find(line => line.name === 'hanging').env;
// The list has no line with every kind of receiver and none in which a copy is lost while receivers are faulty.
const RUNS = [...LINES, {name: 'receivers', env: {...HANGING, RECEIVERS: 'hang=3 slow=4 refuse=5 fail=6 partial=7', LOSE: 'alerting=1@70'}}];
const sound = RUNS.map(({name, env}) => ({name, env, ...look(records(env))}));
const LARGEST = customerName(1), UNAPPROVED = customerName(2);

// Finds the records of one batch or alert.
function look(input) {
  const {settings: s, run} = input, key = (...parts) => parts.join(' ');
  const batches = run.batches.filter(b => b.kind === 'ordinary').sort((a, b) => a.due - b.due);
  const row = new Map(input.stored.map(r => [key(r[0], r[1]), r]));
  const alert = new Map(input.alerts.map(a => [key(a[1], a[2]), a])), receipt = new Map(input.receipts.map(r => [r[1], r]));
  const steadyEnd = (s.warmupSeconds + s.steadySeconds) * 1000;
  const lost = input.losses.map(l => ({...l, from: Date.parse(l.killedAt) - START, asked: Date.parse(l.askedAt) - START}));
  const searched = new Set(input.lookups.map(l => key(l.customer, l.first)));
  return {
    input, s, batches, lost, small: customerName(s.customers), burstEnd: steadyEnd + s.burstSeconds * 1000,
    kind: customer => s.delivery.receivers[customer] ?? 'healthy',
    stored: b => row.get(key(b.customer, b.first)),
    // The look-ups would contradict a change of their batches.
    unsearched: b => !searched.has(key(b.customer, b.first)),
    alert: b => alert.get(key(b.customer, 'evt-' + b.first)),
    receipt: b => receipt.get(b.customer + '#evt-' + b.first)
  };
}

// The parts of a run with limits of their own, the end of their names in a reason, and the batches that the 95% count.
function partsOf({s, lost, burstEnd}) {
  const quiet = b => !lost.some(l => b.due > l.from - 45000 && b.due < l.from + 60000);
  return [
    {part: 'steady', name: '', in: b => b.phase === 'steady' && quiet(b), among: b => b.phase === 'steady'},
    {part: 'first', name: ', in the first minutes', in: b => b.phase === 'warmup', among: b => b.phase === 'warmup' || b.due < 60000, alertsOnly: true},
    ...lost.map(l => ({part: 'loss', name: `, while copy ${l.copy} of ${l.service} was lost`, in: b => b.due > l.from && b.due < l.from + 60000, among: b => b.due > l.from - 1000 && b.due < l.from + 60000})),
    // Until its queue is empty, what the largest customer sends after the burst belongs to the burst.
    ...s.burstSeconds ? [{part: 'burst', name: ', in the burst', in: b => b.phase === 'burst', among: b => b.phase === 'burst' || b.phase === 'afterBurst' && b.customer === LARGEST},
      {part: 'after', name: ', after the burst', in: b => b.phase === 'afterBurst' && b.due > burstEnd + 1000, among: b => b.phase === 'afterBurst'}] : []
  ];
}

// How long an event or its alert takes from the first attempt, or for `firstSent` from its scheduled time.
const DELAY = {
  accepted: (run, put, b, ms) => put(b, 'accepted', b.attempted + ms),
  searchable(run, put, b, ms) {
    put(run.stored(b), 2, START + DATABASE + b.attempted + ms);
    put(run.stored(b), 3, START + DATABASE + b.attempted + ms);
  },
  firstSent(run, put, b, ms) {
    put(b, 'attempted', b.due + ms);
    put(b, 'accepted', b.due + ms + 40);
    DELAY.searchable(run, put, b, 400);
  },
  delivered(run, put, b, ms) {
    for (let first = b.first; first < b.first + b.count; first += 100) {
      const one = {...b, first};
      put(run.receipt(one), 5, START + RECEIVER + b.attempted + ms);
      put(run.alert(one), 7, START + DATABASE + b.attempted + ms + 10);
    }
  }
};
const FIGURES = {accepted: ['acceptMs', 'accepted'], searchable: ['searchMs', 'searchable'], firstSent: ['scheduleMs', 'first sent'], delivered: [null, 'of required alerts delivered']};
const limitOf = (s, figure) => figure === 'delivered' ? s.delivery.limitMs : s.limits[FIGURES[figure][0]];
// So many batches are more than 5% of them.
const tooMany = (run, part, customer) => Math.floor(run.batches.filter(b => b.customer === customer && part.among(b)).length * 0.05) + 1;
const last = (run, part, customer, n) => {
  const own = run.batches.filter(b => b.customer === customer && part.in(b) && run.unsearched(b));
  assert.ok(own.length >= n && n > 0, `${customer} has only ${own.length} batches${part.name}`);
  return own.slice(-n);
};

const text = value => value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
// A case belongs to a group, which stands beside the fields that it breaks. `relaxed` is the verdict with that rule, if it differs.
function* cases(run) {
  const {s, input, small, lost, burstEnd} = run, all = partsOf(run), limits = s.limits;
  const drainFrom = s.burstSeconds ? burstEnd : input.run.endMs;
  const final = run.batches.filter(b => b.customer === small && run.unsearched(b)).at(-1);

  // The three limits and the start of sending.
  for (const part of all) for (const customer of [LARGEST, small]) for (const figure of Object.keys(FIGURES)) {
    if (part.alertsOnly && figure !== 'delivered') continue;
    const limit = figure === 'firstSent' && part.part === 'burst' && customer === LARGEST ? 30000 : limitOf(s, figure);
    const late = ms => put => { for (const b of last(run, part, customer, tooMany(run, part, customer))) DELAY[figure](run, put, b, ms); };
    const reason = new RegExp(`^${text(customer + part.name)}: 95% ${FIGURES[figure][1]} within \\d+ ms.*limit ${limit} ms$`);
    const widened = part.part === 'loss' && ['searchable', 'firstSent'].includes(figure);
    yield {group: figure, name: `${customer}${part.name}: ${figure} just too late`, change: late(limit + 1), verdict: 'missed', reason, ...widened && {relaxed: 'pass'}};
    if (widened) yield {group: figure, name: `${customer}${part.name}: ${figure} too late for either rule`, change: late(30001), verdict: 'missed', reason: /within 30001 ms/};
  }

  // The working values for repeated attempts, apart from losses.
  for (const part of all.filter(p => ['steady', 'burst', 'after'].includes(p.part))) for (const customer of [LARGEST, small]) {
    const counts = b => b.due >= 120000 && part.in(b);
    const where = {steady: 'steady load', burst: 'the burst', after: 'steady load after the burst'}[part.part];
    yield {group: 'repeated', name: `${customer}${part.name}: too many attempts`, verdict: 'missed', reason: new RegExp(`^${customer}: [\\d.]+% more attempts in ${where}, working value`), change(put) {
      const own = run.batches.filter(b => b.customer === customer && part.among(b) && b.due >= 120000);
      const least = Math.floor(own.length * (part.part === 'burst' ? 0.05 : 0.01)) + 1;
      own.filter(counts).slice(-least).forEach(b => put(b, 'attempts', 2));
    }};
    yield {group: 'repeated', name: `${customer}${part.name}: one batch accepted after more than 10 s`, verdict: 'missed', reason: /accepted 10001 ms after its first attempt/,
      change: put => DELAY.accepted(run, put, run.batches.filter(b => b.customer === customer && counts(b)).at(-1), 10001)};
  }

  // Every event has to be accepted, stored and published once.
  for (const customer of [LARGEST, small, UNAPPROVED]) for (const phase of new Set(run.batches.map(b => b.phase))) {
    const b = run.batches.filter(b => b.customer === customer && b.phase === phase && run.unsearched(b)).at(-1), row = run.stored(b), reason = /^\d+ events did not finish/;
    const where = `one batch of ${customer} in ${phase}`;
    yield {group: 'unfinished', name: `never accepted: ${where}`, verdict: 'missed', reason, change(put) { put(b, 'accepted', null); put(input, 'stored', input.stored.filter(r => r !== row)); }};
    yield {group: 'unfinished', name: `never stored: ${where}`, verdict: 'missed', reason, change(put) { put(input, 'stored', input.stored.filter(r => r !== row)); }};
    yield {group: 'unfinished', name: `never published: ${where}`, verdict: 'missed', reason, change: put => put(row, 3, null)};
    yield {group: 'unfinished', name: `one event set aside: ${where}`, verdict: 'missed', reason, change(put) { put(row, 4, row[4] - 1); put(input, 'aside', [[b.customer, b.first, 1]]); }};
  }
  yield {group: 'unfinished', name: 'a deliberate repeat was never accepted', verdict: 'missed', reason: /deliberate repeats were never accepted/,
    change: put => put(input.run.batches.find(b => b.kind === 'replay'), 'accepted', null)};
  yield {group: 'impossible', name: 'an event is stored twice', stops: /twice/, change: put => put(input, 'stored', [...input.stored, run.stored(final)])};
  yield {group: 'impossible', name: 'an event was never sent', stops: /never sent/, change: put => put(input, 'stored', [...input.stored, [small, 9e6, ...run.stored(final).slice(2)]])};

  // Every alert has to be recorded, whoever receives it, and to arrive wherever that is judged.
  const kinds = new Map();
  for (let i = 1; i <= s.customers; i++) kinds.set(run.kind(customerName(i)), customerName(i));
  for (const [kind, customer] of kinds) {
    const b = run.batches.filter(b => b.customer === customer && b.phase === 'steady').at(-1), row = run.alert(b), receipt = run.receipt(b);
    const without = put => put(input, 'receipts', input.receipts.filter(r => r !== receipt));
    yield {group: 'waiting', name: `never recorded, ${kind} receiver`, verdict: 'missed', reason: /required alerts did not finish/, change(put) { put(input, 'alerts', input.alerts.filter(a => a !== row)); without(put); }};
    yield {group: 'suppressed', name: `suppressed without a cooldown, ${kind} receiver`, verdict: 'missed', reason: /suppressed without a cooldown/,
      change(put) { put(row, 4, 'SUPPRESSED'); put(row, 7, null); without(put); }};
    if (reliable(kind)) yield {group: 'waiting', name: `still waiting for delivery, ${kind} receiver`, verdict: 'missed', reason: /required alerts did not finish/,
      change(put) { put(row, 4, 'PENDING'); put(row, 7, null); without(put); }};
    if (kind === 'healthy') for (const state of ['FAILED', 'PARTIAL']) {
      yield {group: 'undelivered', name: `ended as ${state}, ${kind} receiver`, verdict: 'missed', reason: /not delivered to a healthy receiver/,
        change(put) { put(row, 4, state); if (state === 'FAILED') { put(row, 7, null); without(put); } }};
    }
    yield {group: 'impossible', name: `recorded twice, ${kind} receiver`, stops: /alert twice/, change: put => put(input, 'alerts', [...input.alerts, row.with(3, 'another')])};
  }
  const healthy = run.batches.filter(b => b.customer === small).at(-1), breach = (name, change) => ({group: 'breach', name, verdict: 'breach', change});
  yield {group: 'impossible', name: 'an alert without an event', stops: /no sent event/, change: put => put(input, 'alerts', [...input.alerts, run.alert(healthy).with(2, 'evt-9000000').with(3, 'another')])};
  yield breach('the receiver saw something wrong', put => put(input.receipts[0].violations, 'alert of another customer', 1));
  yield breach('the receiver forgot an alert', put => put(input.receipts[0], 'forgotten', 1));
  yield breach('an unknown alert arrived', put => put(input, 'receipts', [...input.receipts, run.receipt(healthy).with(1, 'unknown')]));
  yield breach('an alert arrived at another customer', put => put(run.receipt(healthy), 0, LARGEST));
  yield breach('an alert was confirmed more often than sent', put => put(run.receipt(healthy), 6, 2));
  yield breach('a delivered alert has no receipt', put => put(input, 'receipts', input.receipts.filter(r => r !== run.receipt(healthy))));
  yield breach('the unapproved customer got an alert', put => put(run.alert({customer: UNAPPROVED, first: 0}), 4, 'SENT'));

  // Every queue has to be empty in time. Each case leaves one thing in one queue for too long.
  const until = drainFrom + limits.emptyMs + 1, reason = new RegExp(`, limit ${limits.emptyMs} ms$`), at = clock => START + clock + until;
  const drain = (queue, change) => ({group: 'drain', name: `${queue} after 5 minutes`, verdict: 'missed', reason, change});
  yield drain('unaccepted', put => put(final, 'accepted', until));
  yield drain('unstored', put => { put(run.stored(final), 2, at(DATABASE)); put(run.stored(final), 3, at(DATABASE)); });
  yield drain('unpublished', put => put(run.stored(final), 3, at(DATABASE)));
  yield drain('unrecorded', put => { put(run.alert(final), 6, at(DATABASE)); put(run.alert(final), 7, at(DATABASE) + 50); put(run.receipt(final), 5, at(RECEIVER) + 40); });
  yield drain('undelivered', put => { put(run.alert(final), 7, at(DATABASE) + 10); put(run.receipt(final), 5, at(RECEIVER)); });

  // Look-ups through the gateway.
  const looked = input.lookups.at(-1);
  yield {group: 'lookups', name: 'a visible event was found too late', verdict: 'missed', reason: /look-ups did not find a visible event/,
    change(put) { put(looked, 'found', looked.found + 5000); put(looked, 'ended', looked.found); }};
  yield {group: 'lookups', name: 'a visible event was never found', verdict: 'missed', reason: /look-ups did not find a visible event/,
    change(put) { put(looked, 'found', null); put(looked, 'ended', looked.started + 20000); }};
  yield {group: 'lookups', name: 'an event was found before its commit', verdict: 'unfit', reason: /contradict the commit times/, change: put => put(looked, 'found', looked.started + 1)};
  yield {group: 'lookups', name: 'nobody looked', verdict: 'unfit', reason: lost.some(l => l.service === 'gateway') ? /No gateway look-up|did no work/ : /No gateway look-up/, change: put => put(input, 'lookups', [])};
  yield {group: 'lookups', name: 'no look-up saw an event missing first', verdict: 'unfit', reason: /No gateway look-up/, change: put => { for (const l of input.lookups) put(l, 'lastMissing', null); }};
  for (const customer of [LARGEST, small]) yield {group: 'lookups', name: `the proof for ${customer} comes too late to decide`, verdict: 'unfit', reason: /only within \d+ ms for certain/, change(put) {
    // Committed within the limit. Nothing proves for five more seconds that they were visible.
    for (const row of input.stored) put(row, 3, START + DATABASE + input.run.endMs + 20000);
    for (const b of last(run, all[0], customer, tooMany(run, all[0], customer))) put(run.stored(b), 2, START + DATABASE + b.attempted + limits.searchMs - 1);
  }};

  // The records have to cover the whole run.
  const unfit = (group, name, reason, change) => ({group, name, verdict: 'unfit', reason, change});
  const window = [s.warmupSeconds * 1000 + 20000, s.warmupSeconds * 1000 + 52000];
  const apart = (list, time) => list.filter(x => time(x) < window[0] || time(x) > window[1]);
  yield unfit('samples', 'the queues were never sampled', /not sampled/, put => put(input, 'samples', []));
  yield unfit('samples', 'the queues were not sampled for a while', /not sampled/, put => put(input, 'samples', apart(input.samples, x => x.at - START - DATABASE)));
  yield unfit('hardware', 'docker stats are missing', /Hardware use/, put => put(input, 'stats', ''));
  yield unfit('hardware', 'docker stats have a gap', /Hardware use/, put => put(input, 'stats', apart(input.stats.split('\n').filter(Boolean), line => line.split('\t')[0] * 1000 - START).join('\n')));
  yield unfit('hardware', 'the machine was never measured', /Hardware use/, put => put(input.machine, 'samples', []));
  yield unfit('hardware', 'the machine was not measured for a while', /Hardware use/, put => put(input.machine, 'samples', apart(input.machine.samples, x => x.at)));
  yield unfit('otherCpu', 'other containers were busy', /Other containers used/, put => put(input, 'stats', input.stats.replace(/(something-else\t)[\d.]+/g, `$1${8 * limits.otherCpuPercent + 1}`)));
  yield unfit('stolen', 'the host withheld time', /withheld/, put => { for (const x of input.machine.samples) put(x, 'stolen', 5.1); });
  yield unfit('clock', 'the clocks moved apart', /clocks of loader and database/, put => put(input.clocks.after, 'offsetMs', DATABASE + limits.clockMs));
  yield unfit('clock', 'the clocks moved apart the other way', /clocks of loader and database/, put => put(input.clocks.before, 'offsetMs', DATABASE + limits.clockMs));
  yield unfit('clock', 'the clocks were compared badly at the end', /clocks of loader and database/, put => put(input.clocks.after, 'uncertaintyMs', limits.clockMs));
  yield unfit('clock', 'the clocks were compared badly', /clocks of loader and database/, put => put(input.clocks.before, 'uncertaintyMs', limits.clockMs));
  yield unfit('receiverClock', 'the clocks of the receivers were never compared', /never compared/, put => put(input, 'clockSamples', []));
  yield unfit('receiverClock', 'the clocks of the receivers were not compared for a while', /not compared for/, put => put(input, 'clockSamples', apart(input.clockSamples, x => x.at - START)));
  yield unfit('receiverClock', 'a comparison of the clocks is broken', /broken/, put => put(input.clockSamples, 5, null));
  yield unfit('receiverClock', 'the clocks of the receivers moved apart', /moved \d+ ms apart/, put => { for (const x of input.clockSamples.slice(-30)) put(x, 'offsetMs', x.offsetMs + limits.clockMs + 1); });
  yield unfit('receiverClock', 'a clock stepped near deliveries', /cannot be checked/, put => { for (const x of input.clockSamples.slice(100)) put(x, 'offsetMs', x.offsetMs + 100); });
  yield unfit('settled', 'a delivery was recorded before its confirmation', /recorded before the receiver confirmed/, put => put(run.alert(healthy), 7, run.alert(healthy)[7] - 100));
  yield unfit('settled', 'no delivery could be compared with its receiver', /No recorded delivery was compared/, put => { for (const r of input.receipts.slice(1)) if (r[6]) put(r, 6, 0); });

  // Every customer has to be judged in every part.
  const drop = (put, gone) => {
    const own = input.run.batches.filter(gone), batches = new Set(own.map(b => b.customer + ' ' + b.first));
    // The alert of an event has the customer and the event in its ID. See sound.mjs.
    const alerts = new Set(own.flatMap(b => b.kind === 'private' ? [b.customer + '#private-' + b.customer]
      : Array.from({length: Math.ceil(b.count / 100)}, (_, i) => b.customer + '#evt-' + (b.first + i * 100))));
    put(input.run, 'batches', input.run.batches.filter(b => !gone(b)));
    put(input, 'stored', input.stored.filter(r => !batches.has(r[0] + ' ' + r[1])));
    put(input, 'lookups', input.lookups.filter(l => !batches.has(l.customer + ' ' + l.first)));
    put(input, 'alerts', input.alerts.filter(a => !alerts.has(a[3])));
    put(input, 'receipts', input.receipts.filter(r => !alerts.has(r[1])));
  };
  for (const customer of [LARGEST, small]) {
    yield unfit('roster', `${customer} is not in the records`, /of \d+ customers are in the records/, put => drop(put, b => b.customer === customer));
    for (const [phase, reason] of [['steady', /sent nothing in the scored time/], ['burst', /sent nothing in the burst/], ['afterBurst', /sent nothing after the burst/]]) {
      if (run.batches.some(b => b.phase === phase)) yield unfit('roster', `${customer} sent nothing in ${phase}`, reason, put => drop(put, b => b.customer === customer && b.phase === phase));
    }
    for (const part of all.filter(p => p.part === 'loss')) yield unfit('roster', `${customer} sent nothing${part.name}`, new RegExp(text(`${customer}${part.name}: no `)),
      put => drop(put, b => b.customer === customer && part.among(b)));
    yield unfit('roster', `${customer} had no alert in the first minutes`, new RegExp(text(`${customer}, in the first minutes: no required alert`)),
      put => drop(put, b => b.customer === customer && (b.phase === 'warmup' || b.due < 60000)));
    yield unfit('roster', `no batch of ${customer} counts for repeated attempts`, /counts for repeated attempts/,
      put => { for (const b of run.batches) if (b.customer === customer && b.phase === 'steady' && b.due >= 120000) put(b, 'due', 119000); });
  }
  for (const phase of ['steady', 'burst', 'afterBurst']) {
    const own = run.batches.filter(b => b.phase === phase);
    if (own.length) yield unfit('ownDelay', `the loader was slow in ${phase}`, /loader itself sent/, put => own.slice(0, Math.floor(own.length / 100) + 1).forEach(b => put(b, 'ownDelay', limits.ownDelayMs + 1)));
  }

  // Everything that the settings ask for has to take part.
  yield unfit('reader', 'the live reader did not finish', /live reader did not finish/, put => put(input, 'reader', null));
  yield unfit('reader', 'the live reader ran too long', /ran \d+ s into the scored time/, put => put(input.reader, 'toMs', s.warmupSeconds * 1000 + 5001));
  yield unfit('reader', 'the live reader asked for nothing', /live reader asked for nothing/, put => put(input.reader, 'requests', 0));
  if (s.auditors) {
    const {auditors} = input;
    yield unfit('auditors', 'the auditors did not finish', /auditors did not finish/, put => put(input, 'auditors', null));
    for (const kind of Object.keys(auditors.answered)) {
      const answers = (yes, no) => put => { put(auditors.answered, kind, yes); put(auditors.stillRefused, kind, no); };
      yield unfit('auditors', `the auditors got no answer of the kind ${kind}`, /^Auditors got no answer to any of their /, answers(0, 0));
      for (const [what, yes] of [['every', 0], ['most of the', 41]]) {
        yield {group: 'auditors', name: `${what} ${kind} stayed refused`, change: answers(yes, 42), verdict: 'missed', reason: new RegExp(`^Auditors: 42 of ${yes + 42} .* were refused again after their one repeat$`)};
      }
    }
    yield {group: 'auditors', name: 'ordinary lists were slow', change: put => put(auditors.p95Ms, 'list', 2001), verdict: 'missed', reason: /^Auditors: 95% of the ordinary lists within 2001 ms, limit 2000 ms$/};
    yield unfit('auditors', 'no report was read to its end', /No auditor read a report to its end/, put => put(auditors, 'exports', 0));
    yield unfit('auditors', 'no report was given up', /No auditor gave up a report/, put => put(auditors, 'abandoned', 0));
    yield unfit('auditors', 'a gateway answered no auditor', /A gateway answered nothing to the auditors/, put => put(auditors.copies, 0, 0));
    yield unfit('auditors', 'a connection of an auditor broke', /connections of the auditors broke/, put => put(auditors, 'unexplained', 1));
    yield unfit('auditors', 'an auditor waited in vain', /ended by their own client/, put => put(auditors, 'waitedInVain', 1));
  }
  for (let copy = 0; copy < s.copies.intake; copy++) {
    const name = `Copy ${copy + 1} of intake`, others = b => (b.copy + 1) % s.copies.intake;
    yield unfit('intake', `${name} answered nothing`, new RegExp(`${name} answered nothing`), put => { for (const b of input.run.batches) if (b.copy === copy) put(b, 'answered', b.answered.with(copy, 0)); });
    yield unfit('intake', `${name} accepted nothing`, new RegExp(`${name} accepted nothing`), put => { for (const b of input.run.batches) if (b.copy === copy) put(b, 'acceptedBy', others(b)); });
    yield unfit('intake', `${name} got nothing`, new RegExp(`${name} (got|answered nothing)`), put => { for (const b of input.run.batches) if (b.copy === copy) put(b, 'copy', others(b)); });
    yield unfit('intake', `${name} accepted less than its share`, new RegExp(`${name} accepted [\\d.]+% of`),
      put => { input.run.batches.filter(b => b.acceptedBy === copy).forEach((b, i) => { if (i % 2) put(b, 'acceptedBy', others(b)); }); });
  }
  for (let copy = 0; copy < s.copies.gateway; copy++) {
    yield unfit('gateway', `copy ${copy + 1} of the gateway answered nothing`, new RegExp(`Copy ${copy + 1} of the gateway gave no useful answer`),
      put => { put(input.run.lookupsByGateway, copy, 0); put(input.reader.byGateway, copy, 0); });
  }
  for (const [i, l] of lost.entries()) {
    const row = input.losses[i], shifted = ms => Object.fromEntries(['askedAt', 'killedAt', 'startedAt', 'healthyAt'].map(k => [k, new Date(Date.parse(row[k]) + ms).toISOString()]));
    const loss = (name, reason, change) => unfit('loss', `${l.service}: ${name}`, reason, change), at = value => put => put(input.losses, i, {...row, ...value});
    yield loss('was not lost', /was not lost as planned/, at({service: 'nobody'}));
    yield loss('was lost too late', /was lost \d+ s after its time/, at(shifted(6000)));
    yield loss('never started again', /did not come back/, at({startedAt: ''}));
    yield loss('never became healthy', /did not come back/, at({healthyAt: ''}));
    yield loss('came back too early', /was away for/, at({startedAt: row.killedAt}));
    const changes = input.run.service[l.service];
    if (!changes) continue;
    const own = changes.filter(c => c.copy === l.copy - 1), only = keep => put => put(input.run.service, l.service, changes.filter(c => !own.includes(c) || keep(c)));
    yield loss('never left the balancer', /went on sending/, only(() => false));
    yield loss('never returned to the balancer', /did no work after its loss/, only(c => !c.inService));
  }
}

const REPORTED = 'only told, no limit was agreed', SETTING = 'a setting, which settings() checks', OUTCOME = 'the outcome itself', SAME = 'the same measurement as a judged one, over other events or from another start';
// Which cases break each field of a result, or why none has to. A new field needs a line here.
const FIELDS = [
  ['verdict', OUTCOME], ['{missed,unfit}', OUTCOME], ['lossRules.**', OUTCOME],
  ['rules.*', SETTING], ['notes.**', REPORTED], ['notes', REPORTED], ['firstMinuteScored', REPORTED], ['{worst,smallest,largest}', REPORTED], ['analyzed', REPORTED],
  ['unfinished.*', ['unfinished']], ['customers.*.unfinished.*', ['unfinished']], ['emptyAfterMs', ['drain', 'unfinished', 'waiting']],
  ['judged.*.name', SETTING], ['judged.*.worst.{accepted,searchable,firstSent,delivered}.customer', REPORTED],
  ...Object.keys(FIGURES).map(figure => [`judged.*.worst.${figure}.p95`, [figure]]),
  ['losses', 'nothing was planned'], ['losses.*.{service,copy}', ['loss']], ['losses.*.{askedMs,fromMs,startedMs,healthyMs,outMs,backMs}', ['loss']], ['losses.*.toMs', ['loss']],
  ['unanswered.**', 'the final checks allow repeated records only for these'],
  ['retries.fromMs', SETTING], ['retries.customers.*.{steady,burst,afterBurst}.{repeatedPercent,slowestMs}', ['repeated']], ['retries.customers.*.*.batches', ['roster']],
  ['reader.{toMs,requests}', ['reader']], ['reader.{fromMs,retries}', REPORTED], ['reader.byGateway.*', ['gateway']],
  ['auditors', 'nothing was planned'], ['auditors.{answered,stillRefused}.*', ['auditors']], ['auditors.p95Ms.list', ['auditors']], ['auditors.{exports,abandoned,unexplained,waitedInVain}', ['auditors']], ['auditors.copies.*', ['auditors']],
  ['auditors.{refused,p95Ms,slowestMs}.*', REPORTED], ['auditors.{exportedEvents,cutAtEnd,broken,endedByClient}', REPORTED], ['auditors.longestExport.*', REPORTED],
  ['copies.intake.*.{firstSentPercent,answered,refused,acceptedEvents,acceptedPercent}', ['intake']], ['copies.intake.*.tried', REPORTED], ['copies.gateway.*.{answered,percent}', ['gateway']],
  ['customers.*.events', ['unfinished', 'roster']], ['customers.*.refusals', REPORTED], ['customers.*.longestRefusals', REPORTED], ['customers.*.mostAttempts', ['repeated']],
  ['customers.*.atStart.**', REPORTED],
  ['customers.*.{steady,burst,afterBurst}.accepted.fromFirstAttempt.p95', ['accepted']], ['customers.*.{steady,burst,afterBurst}.searchable.fromFirstAttempt.p95', ['searchable']],
  ['customers.*.{steady,burst,afterBurst}.searchable.{atLeast,atMost}.p95', ['lookups', 'searchable']], ['customers.*.{steady,burst,afterBurst}.firstSent.p95', ['firstSent']],
  ['customers.*.{steady,burst,afterBurst}.events', ['roster']],
  ['customers.*.{warmup,firstMinute}.**', 'acceptance and search of the first minutes are not judged'], ['customers.*.{steady,burst,afterBurst}.**', SAME], ['all.**', SAME],
  ['delivery.limitMs', SETTING], ['delivery.waiting', ['waiting']], ['delivery.breaches', ['breach']],
  ['delivery.{healthy,unapproved,faulty}.notRecorded', ['waiting']], ['delivery.{healthy,unapproved,faulty}.wronglySuppressed', ['suppressed']], ['delivery.{healthy,unapproved}.pending', ['waiting']],
  ['delivery.healthy.{failed,partial}', ['undelivered']], ['delivery.healthy.required', ['roster']], ['delivery.healthy.delivered', ['undelivered', 'suppressed']],
  ['delivery.*.{alerts,required,delivered,suppressed,failed,partial,pending}', 'a receiver that is faulty on purpose or not approved has nothing else to reach'],
  ['delivery.check.{compared,contradicted}', ['settled']], ['delivery.check.unchecked', ['receiverClock']], ['delivery.check.{settledLate,maxMsAfterConfirmation,mostAllowedMs}', REPORTED],
  ['delivery.clock.{longestGapMs,broken,lowestOffsetMs,highestOffsetMs}', ['receiverClock']], ['delivery.clock.**', REPORTED],
  ['delivery.customers.*.receiver', SETTING], ['delivery.customers.*.{steady,burst,afterBurst,warmup}.delivered.fromFirstAttempt.p95', ['delivered']], ['delivery.customers.*.notRecorded', ['waiting']],
  ['delivery.customers.*.wronglySuppressed', ['suppressed']], ['delivery.customers.*.{steady,burst,afterBurst,warmup,firstMinute}.**', SAME], ['delivery.customers.*.*', 'the groups of customers above are judged'],
  ['drain.{after,fromMs}', SETTING], ['drain.queues.*.afterMs', ['drain', 'unfinished', 'waiting']], ['drain.queues.*.{most,oldestMs,customer}', REPORTED],
  ['clocks.{before,after}.{offsetMs,uncertaintyMs}', ['clock']], ['clocks.{before,after}.at', REPORTED], ['clocks.driftLimitMs', SETTING],
  ['ownDelay.eventsTooLate', ['ownDelay']], ['ownDelay.scoredEvents', ['roster']],
  ['lookups.{confirmed,contradicted,tooSlow}', ['lookups']], ['lookups.contradictions', ['lookups']], ['lookups.**', REPORTED],
  ['hardware.{otherContainersPercentMean}', ['otherCpu']], ['hardware.stolenPercentMean', ['stolen']], ['hardware.{samples,longestGapMs}', ['hardware']], ['hardware.{cpus,busyPercentMean}', REPORTED],
  ['hardware.{services,disk}.**', REPORTED], ['queues.*.atMs', ['samples']], ['queues.**', REPORTED]
];
const LIMITS = {acceptMs: ['accepted'], scheduleMs: ['firstSent'], searchMs: ['searchable'], emptyMs: ['drain'], clockMs: ['clock', 'receiverClock'], ownDelayMs: ['ownDelay'], otherCpuPercent: ['otherCpu']};
const DELIVERY = {limitMs: ['delivered'], cooldownSeconds: ['suppressed'], receivers: ['waiting'], slowMs: 'how the receiver behaves', retryAfterSeconds: 'how the receiver behaves'};

// The outcome under each rule. Without a lost copy the rule must not matter. To save time only the first case
// of each group is scored with both rules then.
function outcomes(run, both = true) {
  const {input} = run, rules = input.settings.rules;
  if (input.settings.losses.planned.length) {
    const result = score(input);
    assert.deepEqual([result.verdict, result.missed, result.unfit], ['verdict', 'missed', 'unfit'].map(field => result.lossRules[rules.loss][field]));
    return Object.fromEntries(LOSS_RULES.map(loss => [loss, {...result.lossRules[loss], result: {...result, settings: input.settings}}]));
  }
  return Object.fromEntries((both ? LOSS_RULES : ['strict']).map(loss => {
    const result = score({...input, settings: {...input.settings, rules: {...rules, loss}}});
    return [loss, {verdict: result.verdict, missed: result.missed, unfit: result.unfit, result: {...result, settings: input.settings}}];
  }));
}
// Why an outcome is not the expected one, or null. The table has to agree with it.
function problem({verdict, missed, unfit, result}, loss, expected, reason) {
  if (verdict !== expected) return `${loss}: ${verdict} instead of ${expected}. ${[...missed, ...unfit].slice(0, 3).join(' | ')}`;
  if (reason && ![...missed, ...unfit].some(line => reason.test(line))) return `${loss}: no reason like ${reason} in ${[...missed, ...unfit].slice(0, 3).join(' | ')}`;
  const table = counted(result, exitCode(result.verdict));
  // A run that failed is not in the table at all.
  const met = (result.lossRules ? table[loss] : table.met) ?? 0;
  return met === (expected === 'pass' ? 1 : 0) ? null : `${loss}: the table counts ${met} for ${verdict}`;
}
function tried(run, {name, change, verdict, relaxed = verdict, reason, stops}, both = true) {
  const {put, back} = editor();
  try {
    change(put);
    if (stops) {
      try { score(run.input); } catch (error) { return {found: stops.test(error.message) ? [] : [`${name}: ${error.stack}`]}; }
      return {found: [`${name}: the scoring did not stop`]};
    }
    const seen = outcomes(run, both), wanted = {strict: verdict, relaxed};
    const found = Object.keys(seen).map(loss => problem(seen[loss], loss, wanted[loss], wanted[loss] === 'pass' ? null : reason)).filter(Boolean);
    // The result shares some objects with the records, which are repaired now.
    return {found: found.map(why => `${name}: ${why}`), result: structuredClone(seen.strict.result)};
  } catch (error) {
    return {found: [`${name}: ${error.stack}`]};
  } finally {
    back();
  }
}

const covered = coverage(FIELDS);
for (const run of sound) {
  test(`${run.name}: a sound run passes, and one broken thing is enough to miss or to be unfit`, () => {
    const whole = outcomes(run), found = LOSS_RULES.map(loss => problem(whole[loss], loss, 'pass')).filter(Boolean);
    const before = fields(whole.strict.result);
    const groups = new Set();
    let n = 0;
    for (const one of cases(run)) {
      n++;
      const {found: wrong, result} = tried(run, one, !groups.has(one.group));
      groups.add(one.group);
      found.push(...wrong);
      covered.note(one.group, before, result);
    }
    assert.ok(n > 50);
    nothing(found);
  });
}

test('exactly at the limits a run passes', () => {
  const found = [];
  for (const run of sound) for (const figure of Object.keys(FIGURES)) {
    const all = put => { for (const b of run.batches) if ([LARGEST, run.small].includes(b.customer) && run.unsearched(b)) DELAY[figure](run, put, b, limitOf(run.s, figure)); };
    found.push(...tried(run, {name: `${run.name}: all ${figure} at the limit`, change: all, verdict: 'pass'}).found);
  }
  nothing(found);
});

test('every field of a result and every limit has a case that breaks it, or a reason why not', () => {
  const results = sound.map(run => {
    const {settings, ...result} = outcomes(run, false).strict.result;
    return result;
  });
  nothing(covered.missing(results, [[sound[0].s.limits, LIMITS], [sound[0].s.delivery, DELIVERY]]));
});

// Rows whose places have meanings of their own.
const ROWS = /^(stored|aside|alerts|receipts)\.\*$|^samples\.\*\.customers\.\*$|^run\.lookups/;
// What may be missing, because nothing is judged by it or because something else then finds it.
const HARMLESS = Object.entries({
  'run.batches.*.wanted': 'only the loader uses it', 'run.batches.*.unanswered': 'without it the final checks allow no repeat',
  'lookups.*.asked.*.*': 'only explains a broken look-up', 'lookups.*.{lastMissing,found}': 'one look-up can find its event at once or give up. The cases above break all of them, and one that takes too long',
  'losses.*.askedAt': 'the time at which the copy ended is used instead', 'run.service.*': 'a lost copy that never left the balancer is found, see above',
  'clocks.{before,after}.at': REPORTED, 'machine.disk.*': REPORTED, 'machine.samples.*.disk.*': REPORTED, 'reader.retries': REPORTED,
  'auditors.{exportedEvents,cutAtEnd,broken,endedByClient}': REPORTED, 'auditors.longestExport.*': REPORTED, 'auditors.{refused,slowestMs}.*': REPORTED, '{auditors,analyzed,held,aside}': 'nothing was planned or set aside', 'project': 'without it every container counts as another one', 'stats': 'the cases above break it'
});

test('no value of the records can be null, missing or not a number in a run that passes', () => {
  const found = [], skipped = new Set();
  // The first has every kind of receiver, and the second what only a complete run has.
  for (const [name, only] of [['receivers', /./], ['complete', /^(losses|auditors|reader|run\.service)/]]) {
    const run = sound.find(run => run.name === name), {settings, ...input} = run.input;
    found.push(...withoutValues(input, HARMLESS, skipped, path => ROWS.test(path.join('.')), () => {
      const both = outcomes({...run, input: {settings, ...input}});
      return LOSS_RULES.filter(loss => both[loss].verdict === 'pass' || counted(both[loss].result, exitCode(both[loss].result.verdict))[loss]).map(loss => `passes with ${loss}`);
    }, only).map(why => `${name}, ${why}`));
  }
  for (const [pattern] of HARMLESS) if (!skipped.has(pattern)) found.push(`${pattern} is no value any more`);
  nothing(found);
});

test('the table counts a run only if its exit code and its result agree that it met all limits', () => {
  const found = [];
  for (const run of sound) {
    const {strict: {result}} = outcomes(run), expect = (what, change, exit = 0) => {
      const copy = {...result};
      change(copy);
      const {met, ...rules} = counted(copy, exit);
      if (met || rules.strict) found.push(`${run.name}: ${what} counts`);
    };
    for (const exit of [1, 2, 3, 4, 125]) expect(`exit code ${exit}`, () => {}, exit);
    for (const verdict of ['missed', 'unfit', 'breach', null, undefined]) expect(`verdict ${verdict}`, r => { r.verdict = verdict; });
    for (const field of ['missed', 'unfit']) for (const value of [['a reason'], null, undefined]) expect(`${field} ${value}`, r => { r[field] = value; });
    for (const value of [null, undefined, NaN]) {
      expect(`emptyAfterMs ${value}`, r => { r.emptyAfterMs = value; });
      expect(`unfinished ${value}`, r => { r.unfinished = {...r.unfinished, total: value}; });
      expect(`waiting ${value}`, r => { r.delivery = {...r.delivery, waiting: value}; });
    }
    expect('one unfinished event', r => { r.unfinished = {...r.unfinished, total: 1}; });
    expect('one waiting alert', r => { r.delivery = {...r.delivery, waiting: 1}; });
    expect('a missing part for alerts', r => { delete r.delivery; });
  }
  nothing(found);
});

// The files as the runner writes them for report.mjs.
const filesOf = ({run, stored, aside, samples, stats, clocks, losses, alerts, receipts, clockSamples, reader, held, analyzed, auditors, machine, lookups}) => ({
  'run.json': JSON.stringify({...run, machine, lookups}), 'stages.txt': jsonLines([...stored.map(r => ['stored', ...r]), ...aside.map(r => ['aside', ...r])]),
  'queues.txt': jsonLines(samples), 'stats.txt': stats, 'clock-before.json': JSON.stringify(clocks.before), 'clock-after.json': JSON.stringify(clocks.after),
  'losses.txt': jsonLines(losses), 'alerts.txt': jsonLines(alerts), 'receipts.txt': jsonLines(receipts), 'receiver-clock.txt': jsonLines(clockSamples),
  ...reader && {'reader.json': JSON.stringify(reader)}, 'held.json': held ? JSON.stringify(held) : '', 'auditors.json': auditors ? JSON.stringify(auditors) : '', 'analyzed.txt': jsonLines(analyzed)
});
const SENTENCE = {pass: /^All limits were met/m, missed: /^The limits were missed\.$/m, unfit: /^This run cannot be scored\.$/m, breach: /^An alert reached the wrong place, or its record is wrong\.$/m};

test('the exit code, the file, the summary and the table of a series say the same', () => {
  const runs = [], expected = [];
  for (const run of sound) {
    const chosen = [null, 'missed', 'unfit', 'breach'].map(verdict => verdict && [...cases(run)].find(c => c.verdict === verdict && !c.relaxed));
    // What only one rule forgives, seen with either of them.
    const widened = [...cases(run)].find(c => c.relaxed);
    for (const [one, loss] of [...chosen.map(one => [one, 'strict']), ...widened ? LOSS_RULES.map(loss => [widened, loss]) : []]) {
      const {put, back} = editor();
      one?.change(put);
      const {exit, result, summary, errors} = reported('report.mjs', {...run.env, LOSS_RULE: loss}, filesOf(run.input));
      back();
      const verdict = one ? loss === 'relaxed' ? one.relaxed : one.verdict : 'pass', name = `${run.name}-${one ? verdict : 'sound'}${one === widened && widened ? '-widened' : ''}`;
      assert.deepEqual([exit, result?.verdict], [exitCode(verdict), verdict], `${name}: ${errors}`);
      const said = Object.keys(SENTENCE).filter(v => SENTENCE[v].test(summary));
      assert.deepEqual(said, [verdict], name);
      const reasons = prefix => summary.split('\n').filter(line => line.startsWith(prefix)).map(line => line.slice(prefix.length));
      assert.deepEqual([reasons('Limit missed. '), reasons('Unfit to score. ')], [result.missed, result.unfit], name);
      if (result.lossRules) for (const rule of LOSS_RULES) assert.match(summary, new RegExp(`^  ${rule}: ${SENTENCE[result.lossRules[rule].verdict].source.slice(1).replace(/\$$/, '')}`, 'm'), name);
      runs.push({name, n: runs.length, exit, result});
      if (!expected.some(e => e.name === name)) expected.push({name, met: 0, of: 0, rules: result.lossRules && exit !== 1 ? {strict: 0, relaxed: 0} : null});
      const row = expected.find(e => e.name === name);
      row.of++;
      row.met += verdict === 'pass' ? 1 : 0;
      if (row.rules) for (const rule of LOSS_RULES) row.rules[rule] += result.lossRules[rule].verdict === 'pass' ? 1 : 0;
    }
  }
  const table = printed(runs);
  for (const {name, met, of, rules} of expected) {
    assert.match(table, new RegExp(`^\\| ${name} +\\| \\d+ of ${of} +\\| ${met} +\\|`, 'm'));
    if (rules) assert.match(table, new RegExp(`^  ${name}: ${rules.strict} of ${of} with strict, ${rules.relaxed} of ${of} with relaxed$`, 'm'));
  }
});

test('an unknown verdict is no success', () => {
  for (const verdict of [undefined, null, 'passed']) assert.equal(exitCode(verdict), 1);
});
