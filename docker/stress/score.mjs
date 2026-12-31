// Turns the records of a measured run into waiting times for each customer and
// a verdict. No I/O, so tests need no stack. All times are in milliseconds
// since the load began, on the clock of the loader.
import {checkAuditors} from './auditing.mjs';
import {ALERT_QUEUES, EVENT_QUEUES, atStart, drained, peaks} from './backlog.mjs';
import {scoreDelivery} from './delivered.mjs';
import {claiming} from './claiming.mjs';
import {explained} from './copies.mjs';
import {diskUse} from './disk.mjs';
import {parts, retries} from './judge.mjs';
import {checkLookups, LOOKUP_LIMIT_MS, visibility} from './lookups.mjs';
import {heldProblem} from './held.mjs';
import {happened, LOSS_RULES, unanswered} from './losses.mjs';
import {damagedRecords} from './records.mjs';
import {refusedInARow} from './refusal.mjs';
import {clockError, highest, plus, round, sum, waiting, within} from './percentiles.mjs';
import {publication, WORKERS_PER_COPY} from './publication.mjs';
import {FIRST_MINUTE_MS} from './schedule.mjs';

const OWN_DELAY_SHARE = 0.01;
const STOLEN_PERCENT = 5;
// Queues are sampled every 2 s, and docker stats needs a few seconds for each sample.
const QUEUE_GAP_MS = 10000;
const HARDWARE_GAP_MS = 30000;
// A request that began in time can end a little later.
const READER_OVERLAP_MS = 5000;
const READER_COVERS = 0.9;
// The schedule gives equal shares, except that whole batches do not divide evenly.
const SHARE_TOLERANCE_PERCENT = 10;
const PHASES = ['warmup', 'steady', 'burst', 'afterBurst'];
const WHEN = {steady: 'in the scored time', burst: 'in the burst', afterBurst: 'after the burst'};
const STAGES = ['neverAccepted', 'acceptedNotStored', 'storedNotPublished', 'setAside'];

function longestGap(times, from, to) {
  const sorted = times.filter(t => t > from && t < to).sort((a, b) => a - b);
  let gap = 0, last = from;
  for (const t of [...sorted, to]) {
    gap = Math.max(gap, t - last);
    last = t;
  }
  return gap;
}

// Join what the loader saw with what the database holds. A batch can be stored
// in several transactions, so each batch keeps groups of events.
export function join(batches, stored, aside, toLoader) {
  const joined = new Map();
  const key = (customer, first) => customer + ' ' + first;
  for (const b of batches) {
    if (b.kind !== 'replay') joined.set(key(b.customer, b.first), {...b, groups: [], aside: 0});
  }
  const find = (customer, first) => {
    const batch = joined.get(key(customer, first));
    if (!batch) throw Error('The database holds events that were never sent');
    return batch;
  };
  for (const [customer, first, committed, acknowledged, count] of stored) {
    if (committed === null) throw Error('The database did not record commit times');
    find(customer, first).groups.push({
      stored: toLoader(committed), published: acknowledged === null ? null : toLoader(acknowledged), count
    });
  }
  for (const [customer, first, count] of aside) find(customer, first).aside += count;
  return [...joined.values()].map(b => {
    const missing = b.count - sum(b.groups.map(g => g.count));
    if (missing < 0) throw Error('The database holds an event twice');
    if (missing) b.groups.push({stored: null, published: null, count: missing});
    return b;
  });
}

function unfinishedStages(batches) {
  const stages = Object.fromEntries(STAGES.map(s => [s, 0]));
  for (const b of batches) {
    if (b.accepted === null) {
      stages.neverAccepted += b.count;
      continue;
    }
    for (const g of b.groups) {
      if (g.stored === null) stages.acceptedNotStored += g.count;
      else if (g.published === null) stages.storedNotPublished += g.count;
    }
    stages.setAside += b.aside;
    stages.acceptedNotStored -= b.aside;
  }
  return stages;
}

function measure(batches, visible) {
  const accept = from => batches.map(b => [plus(b.accepted, b[from]), b.count]);
  const search = (from, time = g => g.stored) => batches.flatMap(b => b.groups.map(g => [plus(time(g), b[from]), g.count]));
  const both = values => ({fromFirstAttempt: waiting(values('attempted')), fromSchedule: waiting(values('due'))});
  return {
    events: sum(batches.map(b => b.count)),
    accepted: both(accept),
    // By the commit times, which can be too early. The other two are its limits, from the first attempt.
    searchable: {...both(search), atLeast: waiting(search('attempted', visible.notBefore)), atMost: waiting(search('attempted', visible.by))},
    // How long after its scheduled time a batch was first sent.
    firstSent: waiting(batches.map(b => [plus(b.attempted, b.due), b.count])),
    storedToPublished: waiting(batches.flatMap(b => b.groups.map(g => [plus(g.published, g.stored), g.count])))
  };
}

// How many events of one customer waited at each stage at the time of a sample.
// Its events are sent and stored in order, so the counts say which is the oldest.
function waitingAt(batches, sample) {
  const {at, stored, unpublished, unpublishedAge, aside, undelivered, undeliveredAge} = sample;
  let due = 0, accepted = 0, oldestUnaccepted = null, oldestUnstored = null;
  for (const b of batches) {
    if (b.due > at) break;
    due += b.count;
    if (b.accepted !== null && b.accepted <= at) {
      accepted += b.count;
      if (oldestUnstored === null && accepted > stored + aside) oldestUnstored = b.accepted;
    } else if (oldestUnaccepted === null) oldestUnaccepted = b.due;
  }
  const age = since => since === null ? 0 : round(at - since);
  return {
    unaccepted: {count: due - accepted, oldestMs: age(oldestUnaccepted)},
    // A row can commit just before the loader reads its receipt.
    unstored: {count: Math.max(0, accepted - stored - aside), oldestMs: age(oldestUnstored)},
    unpublished: {count: unpublished, oldestMs: round(unpublishedAge)},
    // Alerts, not events. Their age counts from the time they were recorded.
    undelivered: {count: undelivered, oldestMs: round(undeliveredAge)}
  };
}

export function queues(batches, samples, toLoader) {
  const byCustomer = Map.groupBy(batches, b => b.customer);
  for (const list of byCustomer.values()) list.sort((a, b) => a.first - b.first);
  return samples.map(({at, customers}) => {
    const row = {atMs: round(toLoader(at))};
    const each = [...byCustomer].map(([customer, list]) => {
      const [stored = 0, unpublished = 0, unpublishedAge = 0, aside = 0, undelivered = 0, undeliveredAge = 0] = customers[customer] ?? [];
      return [customer, waitingAt(list, {at: toLoader(at), stored, unpublished, unpublishedAge, aside, undelivered, undeliveredAge})];
    });
    for (const stage of ['unaccepted', 'unstored', 'unpublished', 'undelivered']) {
      const [customer, worst] = each.reduce((a, b) => b[1][stage].oldestMs > a[1][stage].oldestMs ? b : a);
      row[stage] = {count: sum(each.map(([, w]) => w[stage].count)), oldestMs: worst[stage].oldestMs,
        worst: worst[stage].count ? {customer, ...worst[stage]} : null};
    }
    return row;
  });
}

const MEMORY = {B: 1 / 1048576, KiB: 1 / 1024, MiB: 1, GiB: 1024};

// Lines of docker stats with the time in seconds in front. Every copy of a
// service counts towards that service.
export function hardware(text, project, from, to) {
  const rounds = new Map();
  for (const line of text.split('\n')) {
    const match = /^(\d+)\t(\S+)\t([\d.]+)%\t([\d.]+)(B|KiB|MiB|GiB) /.exec(line);
    if (!match) continue;
    const at = match[1] * 1000;
    if (at < from || at > to) continue;
    const service = match[2].startsWith(project + '-') ? match[2].slice(project.length + 1).replace(/-\d+$/, '') : 'other';
    const usage = rounds.get(at) ?? rounds.set(at, new Map()).get(at);
    const total = usage.get(service) ?? {cpu: 0, memory: 0};
    usage.set(service, {cpu: total.cpu + Number(match[3]), memory: total.memory + match[4] * MEMORY[match[5]]});
  }
  const services = {};
  for (const name of new Set([...rounds.values()].flatMap(r => [...r.keys()]))) {
    const cpu = [...rounds.values()].map(r => r.get(name)?.cpu ?? 0);
    services[name] = {
      cpuPercentMean: Math.round(sum(cpu) / cpu.length * 10) / 10, cpuPercentMax: Math.round(Math.max(...cpu) * 10) / 10,
      memoryMiBMax: Math.round(Math.max(...[...rounds.values()].map(r => r.get(name)?.memory ?? 0)))
    };
  }
  return {samples: rounds.size, longestGapMs: longestGap([...rounds.keys()], from, to), services};
}

// When the balancer of the loader took a lost copy out of service and when it came back.
function inService(loss, changes) {
  const own = (changes[loss.service] ?? []).filter(c => c.copy === loss.copy - 1 && c.at >= loss.askedMs);
  const at = change => change ? round(change.at) : null;
  const out = own.find(c => !c.inService);
  return {...loss, outMs: at(out), backMs: at(own.find(c => c.inService && c.at > out?.at))};
}

// The copies that the loader calls have to be left alone while they are away and to work afterwards.
function checkBalancer(lost, changes, batches, lookups) {
  const unfit = [], notes = [];
  for (const loss of lost.filter(l => ['intake', 'gateway'].includes(l.service))) {
    const copy = loss.copy - 1, name = `copy ${loss.copy} of ${loss.service === 'gateway' ? 'the gateway' : loss.service}`;
    if (loss.outMs === null) unfit.push(`The loader went on sending to ${name}`);
    const works = loss.service === 'intake' ? batches.some(b => b.attempted > loss.backMs && b.answered[copy])
      : lookups.some(l => (l.asked ?? []).some(([asked, , kind, of]) => of === copy && asked > loss.backMs && [200, 404].includes(kind)));
    if (loss.backMs === null || !works) unfit.push(`C${name.slice(1)} did no work after its loss`);
  }
  for (const [service, list] of Object.entries(changes)) {
    for (const {copy, at} of list.filter(c => !c.inService)) {
      if (lost.some(l => l.service === service && l.copy === copy + 1 && at >= l.askedMs && at <= (l.backMs ?? Infinity))) continue;
      notes.push(`Copy ${copy + 1} of ${service} was taken out of service after ${round(at / 1000)} s, although it was not lost.`);
    }
  }
  return {unfit, notes};
}

// What the loader sent to each copy of intake in the scored time, and what the
// copies of the gateway answered to the live reader and the look-ups. While a copy
// of intake was away, the shares cannot be equal, so `calm` leaves that time out.
function copyShares({intake, gateway}, scored, calm, lookups, reader) {
  const percent = (n, all) => all ? Math.round(1000 * n / all) / 10 : 0;
  const each = (copies, share) => Array.from({length: copies}, (_, copy) => share(copy));
  const events = list => sum(list.map(b => b.count));
  const answers = each(gateway, copy => lookups[copy] + (reader?.byGateway[copy] ?? 0));
  const atIntake = batches => {
    const sent = batches.filter(b => b.attempted !== null);
    const accepted = events(batches.filter(b => b.acceptedBy !== null));
    return each(intake, copy => {
      const own = batches.filter(b => b.acceptedBy === copy);
      const answered = sum(batches.map(b => b.answered[copy]));
      return {
        firstSentPercent: percent(events(sent.filter(b => b.copy === copy)), events(sent)),
        tried: sum(batches.map(b => b.tried[copy])), answered, refused: answered - own.length,
        acceptedEvents: events(own), acceptedPercent: percent(events(own), accepted)
      };
    });
  };
  const accepted = calm.some(b => b.acceptedBy !== null);
  const shares = {
    intake: atIntake(scored),
    gateway: answers.map(answered => ({answered, percent: percent(answered, sum(answers))}))
  };
  const unfit = [];
  const uneven = share => Math.abs(share - 100 / intake) > SHARE_TOLERANCE_PERCENT;
  atIntake(calm).forEach(({firstSentPercent, answered, refused, acceptedEvents, acceptedPercent}, copy) => {
    if (!answered) unfit.push(`Copy ${copy + 1} of intake answered nothing in the scored time`);
    else if (uneven(firstSentPercent)) unfit.push(`Copy ${copy + 1} of intake got ${firstSentPercent}% of the scored events first`);
    // The next copy accepts what one refuses, so the limits can hide a copy that does no work.
    else if (accepted && !acceptedEvents) unfit.push(`Copy ${copy + 1} of intake accepted nothing in the scored time and refused ${refused} batches`);
    else if (accepted && uneven(acceptedPercent)) unfit.push(`Copy ${copy + 1} of intake accepted ${acceptedPercent}% of the accepted events`);
  });
  answers.forEach((answered, copy) => { if (!answered) unfit.push(`Copy ${copy + 1} of the gateway gave no useful answer`); });
  return {shares, unfit};
}

function checkReader(planned, reader, warmup, scoredEnd) {
  if (!planned) return [];
  if (!reader) return ['The live reader did not finish'];
  if (!reader.requests) return ['The live reader asked for nothing'];
  if (planned.during === 'warmup') {
    const beyond = reader.toMs - warmup;
    return beyond > READER_OVERLAP_MS ? [`The live reader of the warm-up ran ${round(beyond / 1000)} s into the scored time`] : [];
  }
  const covered = Math.min(reader.toMs, scoredEnd) - Math.max(reader.fromMs, warmup);
  return covered < READER_COVERS * (scoredEnd - warmup)
    ? [`The live reader covered ${round(covered / 1000)} of ${(scoredEnd - warmup) / 1000} scored seconds`] : [];
}

// The limits for the events of one customer in one part of the run.
function judge(name, measured, limits) {
  const missed = [], undecided = [];
  for (const [figure, limit] of [['accepted', limits.acceptMs], ['searchable', limits.searchMs]]) {
    const {p95} = measured[figure].fromFirstAttempt;
    if (!within(p95, limit)) missed.push(`${name}: 95% ${figure} ${p95 === null ? 'never' : `within ${p95} ms`}, limit ${limit} ms`);
  }
  // The commit times can hide a miss. Look-ups can prove it, and a late proof leaves it open.
  const {fromFirstAttempt: {p95: committed}, atLeast, atMost} = measured.searchable;
  if (within(committed, limits.searchMs)) {
    const but = `${name}: 95% searchable within ${committed} ms by the commit times, but`;
    if (atLeast.p95 > limits.searchMs) missed.push(`${but} look-ups show at least ${atLeast.p95} ms, limit ${limits.searchMs} ms`);
    else if (!within(atMost.p95, limits.searchMs)) undecided.push(`${but} only within ${atMost.p95} ms for certain, limit ${limits.searchMs} ms`);
  }
  // A batch that waits behind another one has no first attempt yet. Without
  // this limit a customer that cannot keep up with the schedule would pass.
  const behind = measured.firstSent.p95;
  if (!within(behind, limits.scheduleMs)) {
    missed.push(`${name}: 95% first sent ${behind === null ? 'never' : `within ${behind} ms of the schedule`}, limit ${limits.scheduleMs} ms`);
  }
  return {missed, undecided};
}

export function score({settings, run, stored, aside, samples, clocks, stats, project, machine, lookups, alerts, receipts, clockSamples, reader, analyzed, diagnosis, losses = [], held = null, auditors = null}) {
  const {limits, rules} = settings;
  const damaged = damagedRecords({settings, run, stored, aside, samples, clocks, machine, lookups, alerts, receipts, analyzed, reader});
  const changes = run.service ?? {};
  const {lost: gone, problems} = happened(settings.losses.planned, settings.losses.lostSeconds, losses, run.startedAtMs);
  const lost = gone.map(loss => inService(loss, changes));
  const offset = (clocks.before.offsetMs + clocks.after.offsetMs) / 2;
  const toLoader = ms => ms - offset - run.startedAtMs;
  const joined = join(run.batches, stored, aside, toLoader);
  const visible = visibility(lookups, joined);
  const roster = [...new Set(joined.map(b => b.customer))];
  const volume = Object.fromEntries(roster.map(c => [c, sum(joined.filter(b => b.customer === c).map(b => b.count))]));

  const customers = {};
  for (const customer of roster) {
    const own = joined.filter(b => b.customer === customer);
    const phases = {};
    for (const phase of PHASES) {
      const batches = own.filter(b => b.phase === phase);
      if (batches.length) phases[phase] = measure(batches, visible);
    }
    const early = own.filter(b => b.due < FIRST_MINUTE_MS);
    if (early.length) phases.firstMinute = measure(early, visible);
    const refusals = {}, sent = run.batches.filter(b => b.customer === customer);
    for (const b of sent) for (const [kind, n] of Object.entries(b.refusals)) refusals[kind] = (refusals[kind] ?? 0) + n;
    customers[customer] = {events: volume[customer], unfinished: unfinishedStages(own), refusals,
      longestRefusals: highest(sent.map(b => refusedInARow(b.refusals))), mostAttempts: highest(own.map(b => b.attempts)), ...phases};
  }
  const stages = Object.fromEntries(STAGES.map(s => [s, sum(roster.map(c => customers[c].unfinished[s]))]));
  const unfinished = {total: sum(Object.values(stages)), ...stages};
  const published = joined.flatMap(b => b.groups.map(g => g.published));
  const largest = roster.reduce((a, b) => volume[b] > volume[a] ? b : a);
  const steadyEnd = (settings.warmupSeconds + settings.steadySeconds) * 1000, burst = settings.burstSeconds > 0;
  const burstEndMs = steadyEnd + settings.burstSeconds * 1000;
  const partsFor = loss => parts({limits, rules: {...rules, loss}, lost, batches: joined, largest, burstEndMs});
  // The limit for alerts and the alerts that it is applied to are the same with both rules for a loss.
  const delivery = settings.delivery && scoreDelivery({settings, joined, alerts, receipts, clockSamples, toLoader, parts: partsFor(rules.loss).filter(p => p.alerts)});
  const queued = delivery?.queued ?? null;
  for (const customer of roster) {
    customers[customer].atStart = atStart(joined.filter(b => b.customer === customer), queued && queued.filter(a => a.customer === customer), settings.warmupSeconds * 1000);
  }
  const emptyAfterMs = published.includes(null) || unfinished.total || delivery?.waiting ? null
    : Math.max(0, round(highest([...joined.map(b => b.accepted), ...published, ...delivery?.finished ?? []]) - run.endMs));

  // The limits for events with one of the rules for a loss.
  function judgeParts(loss) {
    const missed = [], undecided = [], unseen = [];
    const judged = partsFor(loss).map(({name, events, limits: limitsOf, canBeEmpty}) => {
      const worst = {};
      if (events) {
        for (const customer of roster) {
          const own = joined.filter(b => b.customer === customer && events(b));
          if (!own.length) {
            if (!canBeEmpty?.(customer)) unseen.push(`${customer}${name}: no event was sent, so no limit was checked`);
            continue;
          }
          const measured = measure(own, visible);
          const found = judge(customer + name, measured, limitsOf(customer));
          missed.push(...found.missed);
          undecided.push(...found.undecided);
          for (const [figure, {p95}] of [['accepted', measured.accepted.fromFirstAttempt], ['searchable', measured.searchable.fromFirstAttempt], ['firstSent', measured.firstSent]]) {
            if (!worst[figure] || (p95 ?? Infinity) > (worst[figure].p95 ?? Infinity)) worst[figure] = {customer, p95};
          }
        }
      }
      const told = delivery?.judged.find(j => j.name === name)?.worst;
      return {name, worst: {...worst, ...told && {delivered: told}}};
    });
    return {judged, missed, undecided, unseen};
  }
  // From here on both lists are for what no rule for a loss changes.
  const missed = [];
  const {missed: tooOften, ...repeated} = retries(joined, lost, {largest, burstEndMs});
  if (rules.qualification) missed.push(...tooOften);
  if (unfinished.total) missed.push(`${unfinished.total} events did not finish before the drain deadline`);
  // Nothing may be lost, also not for a customer whose receiver is not judged.
  if (delivery?.waiting) missed.push(`${delivery.waiting} required alerts did not finish before the drain deadline`);
  const repeats = run.batches.filter(b => b.kind === 'replay' && b.accepted === null).length;
  if (repeats) missed.push(`${repeats} deliberate repeats were never accepted`);
  if (!unfinished.total && !delivery?.waiting && !within(emptyAfterMs, limits.emptyMs)) {
    missed.push(emptyAfterMs === null ? 'The queues never became empty' : `Queues were empty after ${emptyAfterMs} ms, limit ${limits.emptyMs} ms`);
  }

  const series = queues(joined, samples, toLoader);
  // Without a burst this is the end of the load.
  const drain = {after: burst ? 'burst' : 'load', fromMs: burst ? burstEndMs : run.endMs, queues: {}};
  const left = drained(joined, queued, drain.fromMs);
  const since = series.filter(q => q.atMs >= (burst ? steadyEnd : settings.warmupSeconds * 1000));
  // From the records, because the samples also count the alerts that nobody waits for.
  const alertPeaks = delivery && (since.length ? peaks(queued, since.map(q => q.atMs))
    : Object.fromEntries(Object.keys(ALERT_QUEUES).map(queue => [queue, {most: null, oldestMs: null}])));
  for (const [queue, text] of Object.entries({...EVENT_QUEUES, ...delivery && ALERT_QUEUES})) {
    const peak = field => since.length ? highest(since.map(q => q[queue][field])) : null;
    drain.queues[queue] = {...alertPeaks?.[queue] ?? {most: peak('count'), oldestMs: peak('oldestMs')}, ...left[queue]};
    // If the load ends with the burst, the limit for empty queues says the same.
    if (settings.afterBurstSeconds && !within(left[queue].afterMs, limits.emptyMs)) {
      missed.push(`${text} were ${left[queue].afterMs === null ? 'never drained' : `drained ${left[queue].afterMs} ms`} after the burst, limit ${limits.emptyMs} ms`);
    }
  }

  if (delivery) missed.push(...delivery.missed);

  const drift = clockError(clocks);
  const brokenOff = l => (l.asked ?? []).some(([from, to, kind, copy]) => typeof kind === 'string' && explained(changes.gateway ?? [], {copy, from, to}));
  const checked = checkLookups(lookups, joined, drift, brokenOff);
  if (checked.tooSlow) {
    missed.push(`${checked.tooSlow} gateway look-ups did not find a visible event within ${LOOKUP_LIMIT_MS} ms`);
  }

  const unfit = [...damaged, ...problems, ...delivery?.unfit ?? []];
  if (roster.length !== settings.customers) unfit.push(`${roster.length} of ${settings.customers} customers are in the records`);
  if (!within(drift, limits.clockMs)) unfit.push(`The clocks of loader and database can differ by ${round(drift)} ms more at the end than at the start`);
  const scored = joined.filter(b => b.phase === 'steady');
  // A qualification also judges the burst and the time after it. The other runs only report them.
  const scoredPhases = ['steady', ...rules.qualification ? [...burst ? ['burst'] : [], ...settings.afterBurstSeconds ? ['afterBurst'] : []] : []];
  const ownDelay = {eventsTooLate: 0, scoredEvents: 0};
  for (const phase of scoredPhases) {
    const own = joined.filter(b => b.phase === phase), all = sum(own.map(b => b.count));
    const late = sum(own.filter(b => !within(b.ownDelay, limits.ownDelayMs)).map(b => b.count));
    if (late > OWN_DELAY_SHARE * all) unfit.push(`The loader itself sent ${late} of ${all} events too late ${WHEN[phase]}`);
    ownDelay.eventsTooLate += late;
    ownDelay.scoredEvents += all;
  }
  for (const customer of roster) {
    for (const phase of scoredPhases) if (!customers[customer][phase]) unfit.push(`${customer} sent nothing ${WHEN[phase]}`);
    // A check that saw nothing must not look like one that was passed.
    if (rules.qualification && customers[customer].steady && !repeated.customers[customer]?.steady) {
      unfit.push(`No batch of ${customer} counts for repeated attempts, which begin after ${repeated.fromMs / 1000} s`);
    }
  }

  const window = [settings.warmupSeconds * 1000, run.endMs];
  const usage = hardware(stats, project, run.startedAtMs + window[0], run.startedAtMs + window[1]);
  const readings = machine.samples.filter(m => m.at >= window[0] && m.at <= window[1]);
  const mean = field => readings.length ? Math.round(sum(readings.map(m => m[field])) / readings.length * 10) / 10 : null;
  const other = Math.round((usage.services.other?.cpuPercentMean ?? 0) / machine.cpus * 10) / 10;
  const totals = {cpus: machine.cpus, busyPercentMean: mean('busy'), stolenPercentMean: mean('stolen'), otherContainersPercentMean: other};
  const unrecorded = Math.max(usage.longestGapMs, longestGap(readings.map(m => m.at), ...window));
  if (!usage.samples || !readings.length || !within(unrecorded, HARDWARE_GAP_MS)) {
    unfit.push(`Hardware use was not recorded for ${round(unrecorded / 1000)} s`);
  }
  if (!within(other, limits.otherCpuPercent)) unfit.push(`Other containers used ${other}% of the machine`);
  if (readings.length && !within(totals.stolenPercentMean, STOLEN_PERCENT)) unfit.push(`The host withheld ${totals.stolenPercentMean}% of the CPU time`);

  if (checked.contradicted) unfit.push(`${checked.contradicted} gateway look-ups contradict the commit times`);
  if (!checked.confirmed && scored.some(b => b.groups.some(g => g.stored !== null))) unfit.push('No gateway look-up confirmed a commit time');
  const unsampled = longestGap(series.map(q => q.atMs), 0, run.endMs);
  if (!series.length || !within(unsampled, QUEUE_GAP_MS)) unfit.push(`Waiting events were not sampled for ${round(unsampled / 1000)} s`);
  const sentSteady = run.batches.filter(b => b.phase === 'steady');
  const away = lost.filter(l => l.service === 'intake');
  const calm = sentSteady.filter(b => !away.some(l => (b.attempted ?? b.due) >= l.fromMs && (b.attempted ?? b.due) <= Math.max(l.toMs, l.backMs ?? Infinity)));
  const {shares, unfit: idle} = copyShares(settings.copies, sentSteady, calm, run.lookupsByGateway, reader);
  const balancer = checkBalancer(lost, changes, run.batches, lookups);
  unfit.push(...idle, ...balancer.unfit, ...checkReader(settings.reader, reader, window[0], window[0] + settings.steadySeconds * 1000));
  const notes = [...balancer.notes];
  const behind = roster.filter(c => customers[c].atStart.backlog);
  if (behind.length) notes.push(`${behind.join(', ')} had a backlog or ${behind.length > 1 ? 'were' : 'was'} behind schedule when scoring began. The scored times include that.`);
  const refreshed = analyzed.length ? {fromMs: round(toLoader(analyzed[0].from)), toMs: round(toLoader(analyzed[0].to))} : null;
  if (settings.analyze && !refreshed) unfit.push('The statistics were not refreshed as planned');
  if (refreshed) notes.push(`The statistics of ${settings.analyze.tables.join(' and ')} were refreshed on purpose after ${round(refreshed.fromMs / 1000)} s. The product does not do that.`);
  if (settings.diagnose) notes.push('The diagnosis took part of the time of the database.');
  if (settings.auditors) {
    notes.push(`Auditors worked from second ${settings.auditors.fromSeconds} to second ${settings.auditors.toSeconds} of the load.`);
    const served = auditors ? checkAuditors(auditors, settings.copies.gateway) : {missed: [], unfit: ['The auditors did not finish']};
    missed.push(...served.missed);
    unfit.push(...served.unfit);
  }
  if (settings.heldReport) {
    if (held) notes.push(`A report was held for ${held.heldSeconds} s from second ${settings.heldReport.atSeconds} of the load.`);
    const problem = held ? heldProblem(held) : 'No report was held as planned';
    if (problem) unfit.push(problem);
  }

  // The outcome with one of the rules for a loss, from the same measurements as with the other one.
  function outcome(loss) {
    const own = judgeParts(loss);
    const allMissed = [...own.missed, ...missed];
    // A limit that was missed for certain decides the run without what the records leave open.
    // Whatever it measured, a run with a paused stage says nothing about normal operation.
    const allUnfit = [...unfit, ...own.unseen, ...allMissed.length ? [] : [...own.undecided, ...settings.pause ? ['A stage was paused on purpose'] : []]];
    // A delivery to the wrong place is a failed check, whatever else was measured.
    return {verdict: delivery?.breaches.length ? 'breach' : allUnfit.length ? 'unfit' : allMissed.length ? 'missed' : 'pass',
      missed: allMissed, unfit: allUnfit, judged: own.judged};
  }
  const chosen = outcome(rules.loss);

  const p95 = c => customers[c].steady?.searchable.fromFirstAttempt.p95;
  const slower = (a, b) => (p95(b) ?? Infinity) > (p95(a) ?? Infinity) ? b : a;
  return {
    verdict: chosen.verdict,
    // What the verdict means depends on these.
    rules,
    missed: chosen.missed, unfit: chosen.unfit,
    // So one run answers for either rule. The verdict above and the exit code follow the chosen one.
    ...settings.losses.planned.length && {lossRules: Object.fromEntries(LOSS_RULES.map(loss => [loss, loss === rules.loss ? chosen : outcome(loss)]))},
    unfinished, emptyAfterMs, firstMinuteScored: window[0] < FIRST_MINUTE_MS,
    worst: roster.reduce(slower),
    smallest: roster.reduce((a, b) => volume[b] <= volume[a] ? b : a),
    largest, judged: chosen.judged, losses: lost, unanswered: unanswered(run.batches, lost), retries: repeated,
    notes, analyzed: refreshed, reader, auditors, ...settings.heldReport && {heldReport: held}, copies: shares,
    ...diagnosis && {publication: publication({...diagnosis, toLoader, workers: WORKERS_PER_COPY * settings.copies.enrichment}),
      claiming: claiming({...diagnosis, toLoader, copies: settings.copies.alerting})},
    customers, ...delivery && {delivery: delivery.result},
    drain,
    all: Object.fromEntries([...PHASES.map(p => [p, joined.filter(b => b.phase === p)]),
      ['firstMinute', joined.filter(b => b.due < FIRST_MINUTE_MS)]].filter(([, b]) => b.length).map(([p, b]) => [p, measure(b, visible)])),
    clocks: {...clocks, driftLimitMs: limits.clockMs}, ownDelay,
    lookups: checked, hardware: {...totals, ...usage, disk: diskUse(machine.disk, machine.samples, ...window)}, queues: series
  };
}

// Anything that is no verdict counts as a failed check.
export const exitCode = verdict => ({pass: 0, breach: 1, missed: 3, unfit: 4})[verdict] ?? 1;
