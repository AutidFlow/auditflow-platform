// Turns the records of a measured run into waiting times for each customer and
// a verdict. No I/O, so tests need no stack. All times are in milliseconds
// since the load began, on the clock of the loader.

const OWN_DELAY_SHARE = 0.01;
const STOLEN_PERCENT = 5;
// PostgreSQL notes the time of a commit shortly before others can see it.
const LOOKUP_TOLERANCE_MS = 250;
// Look-ups ask at least twice a second. This leaves room for a slow answer.
const LOOKUP_LIMIT_MS = 2000;
// Queues are sampled every 2 s, and docker stats needs a few seconds for each sample.
const QUEUE_GAP_MS = 10000;
const HARDWARE_GAP_MS = 30000;
const FIRST_MINUTE_MS = 60000;
const PHASES = ['warmup', 'steady', 'burst'];
const STAGES = ['neverAccepted', 'acceptedNotStored', 'storedNotPublished', 'setAside'];

const sum = values => values.reduce((a, b) => a + b, 0);
const round = value => value === null ? null : Math.round(value);
// A long run has more batches than a function can take as arguments.
const highest = values => values.reduce((a, b) => Math.max(a, b), -Infinity);

function longestGap(times, from, to) {
  const sorted = times.filter(t => t > from && t < to).sort((a, b) => a - b);
  let gap = 0, last = from;
  for (const t of [...sorted, to]) {
    gap = Math.max(gap, t - last);
    last = t;
  }
  return gap;
}

// Nearest rank over events. A null value is an event that never finished. It
// is slower than any other, so it cannot improve a percentile by its absence.
export function percentile(weighted, p) {
  const sorted = weighted.filter(([, n]) => n > 0).sort(([a], [b]) => (a ?? Infinity) - (b ?? Infinity));
  // An integer comparison. 0.95 * 100 is not exactly 95 in floating point.
  const rank = Math.ceil(Math.round(p * 1000) * sum(sorted.map(([, n]) => n)) / 1000);
  let reached = 0;
  for (const [value, n] of sorted) {
    reached += n;
    if (reached >= rank) return value;
  }
  return null;
}

function waiting(weighted) {
  const at = p => round(percentile(weighted, p));
  return {p50: at(0.50), p95: at(0.95), p99: at(0.99), unfinished: sum(weighted.filter(([v]) => v === null).map(([, n]) => n))};
}

const plus = (time, from) => time === null || from === null ? null : time - from;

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

function measure(batches) {
  const accept = from => batches.map(b => [plus(b.accepted, b[from]), b.count]);
  const search = from => batches.flatMap(b => b.groups.map(g => [plus(g.stored, b[from]), g.count]));
  const both = values => ({fromFirstAttempt: waiting(values('attempted')), fromSchedule: waiting(values('due'))});
  return {
    events: sum(batches.map(b => b.count)),
    accepted: both(accept),
    searchable: both(search),
    // How long after its scheduled time a batch was first sent.
    firstSent: waiting(batches.map(b => [plus(b.attempted, b.due), b.count])),
    storedToPublished: waiting(batches.flatMap(b => b.groups.map(g => [plus(g.published, g.stored), g.count])))
  };
}

// How many events of one customer waited at each stage at the time of a sample.
// Its events are sent and stored in order, so the counts say which is the oldest.
function waitingAt(batches, sample) {
  const {at, stored, unpublished, unpublishedAge, aside} = sample;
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
    unpublished: {count: unpublished, oldestMs: round(unpublishedAge)}
  };
}

export function queues(batches, samples, toLoader) {
  const byCustomer = Map.groupBy(batches, b => b.customer);
  for (const list of byCustomer.values()) list.sort((a, b) => a.first - b.first);
  return samples.map(({at, customers}) => {
    const row = {atMs: round(toLoader(at))};
    const each = [...byCustomer].map(([customer, list]) => {
      const [stored, unpublished, unpublishedAge, aside] = customers[customer] ?? [0, 0, 0, 0];
      return [customer, waitingAt(list, {at: toLoader(at), stored, unpublished, unpublishedAge, aside})];
    });
    for (const stage of ['unaccepted', 'unstored', 'unpublished']) {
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

function checkLookups(lookups, joined) {
  const byBatch = new Map(joined.map(b => [b.customer + ' ' + b.first, b]));
  let contradicted = 0, confirmed = 0, tooSlow = 0, late = 0, unseen = 0;
  const behindCommit = [];
  const errors = {};
  for (const l of lookups) {
    const stored = byBatch.get(l.customer + ' ' + l.first).groups.map(g => g.stored);
    // The look-up asks for the last event of the batch, which commits last.
    const commit = stored.includes(null) ? null : highest(stored);
    for (const [kind, n] of Object.entries(l.errors)) errors[kind] = (errors[kind] ?? 0) + n;
    if (commit !== null && l.found !== null) behindCommit.push(l.found - commit);
    // An answer without the event came long after its commit, or one with it before.
    if (commit !== null && l.lastMissing !== null && l.lastMissing > commit + LOOKUP_TOLERANCE_MS
        || l.found !== null && (commit === null || l.found < commit - LOOKUP_TOLERANCE_MS)) contradicted++;
    // The gateway did not find a committed event although the look-up kept asking.
    else if (commit !== null && (l.found ?? l.ended) > Math.max(commit, l.started) + LOOKUP_LIMIT_MS) tooSlow++;
    else if (l.found === null) unseen++;
    // Without an earlier answer that lacked the event, this shows only that the commit was not later.
    else if (l.lastMissing === null) late++;
    else confirmed++;
  }
  return {confirmed, contradicted, tooSlow, late, unseen, errors, maxMsAfterCommit: behindCommit.length ? round(highest(behindCommit)) : null};
}

export function score({settings, run, stored, aside, samples, clocks, stats, project, machine, lookups}) {
  const {limits} = settings;
  const offset = (clocks.before.offsetMs + clocks.after.offsetMs) / 2;
  const toLoader = ms => ms - offset - run.startedAtMs;
  const joined = join(run.batches, stored, aside, toLoader);
  const roster = [...new Set(joined.map(b => b.customer))];
  const volume = Object.fromEntries(roster.map(c => [c, sum(joined.filter(b => b.customer === c).map(b => b.count))]));

  const customers = {};
  for (const customer of roster) {
    const own = joined.filter(b => b.customer === customer);
    const phases = {};
    for (const phase of PHASES) {
      const batches = own.filter(b => b.phase === phase);
      if (batches.length) phases[phase] = measure(batches);
    }
    const refusals = {};
    for (const b of run.batches.filter(b => b.customer === customer)) {
      for (const [kind, n] of Object.entries(b.refusals)) refusals[kind] = (refusals[kind] ?? 0) + n;
    }
    customers[customer] = {events: volume[customer], unfinished: unfinishedStages(own), refusals,
      mostAttempts: highest(own.map(b => b.attempts)), ...phases};
  }
  const stages = Object.fromEntries(STAGES.map(s => [s, sum(roster.map(c => customers[c].unfinished[s]))]));
  const unfinished = {total: sum(Object.values(stages)), ...stages};
  const published = joined.flatMap(b => b.groups.map(g => g.published));
  const emptyAfterMs = published.includes(null) || unfinished.total ? null : Math.max(0, round(highest(published) - run.endMs));

  const missed = [];
  for (const [customer, result] of Object.entries(customers)) {
    for (const [name, limit, text] of [['accepted', limits.acceptMs, 'accepted'], ['searchable', limits.searchMs, 'searchable']]) {
      const p95 = result.steady?.[name].fromFirstAttempt.p95;
      if (p95 === null || p95 > limit) {
        missed.push(`${customer}: 95% ${text} ${p95 === null ? 'never' : `within ${p95} ms`}, limit ${limit} ms`);
      }
    }
    // A batch that waits behind another one has no first attempt yet. Without
    // this limit a customer that cannot keep up with the schedule would pass.
    const behind = result.steady?.firstSent.p95;
    if (behind === null || behind > limits.scheduleMs) {
      missed.push(`${customer}: 95% first sent ${behind === null ? 'never' : `within ${behind} ms of the schedule`}, limit ${limits.scheduleMs} ms`);
    }
  }
  if (unfinished.total) missed.push(`${unfinished.total} events did not finish before the drain deadline`);
  else if (emptyAfterMs > limits.emptyMs) missed.push(`Queues were empty after ${emptyAfterMs} ms, limit ${limits.emptyMs} ms`);

  const checked = checkLookups(lookups, joined);
  if (checked.tooSlow) {
    missed.push(`${checked.tooSlow} gateway look-ups did not find a committed event within ${LOOKUP_LIMIT_MS} ms`);
  }

  const unfit = [];
  const drift = Math.abs(clocks.after.offsetMs - clocks.before.offsetMs) + clocks.before.uncertaintyMs + clocks.after.uncertaintyMs;
  if (!(drift <= limits.clockMs)) unfit.push(`The clocks of loader and database can differ by ${round(drift)} ms more at the end than at the start`);
  const scored = joined.filter(b => b.phase === 'steady');
  const late = sum(scored.filter(b => b.ownDelay > limits.ownDelayMs).map(b => b.count));
  const scoredEvents = sum(scored.map(b => b.count));
  if (late > OWN_DELAY_SHARE * scoredEvents) unfit.push(`The loader itself sent ${late} of ${scoredEvents} events too late`);
  for (const customer of roster) if (!customers[customer].steady) unfit.push(`${customer} sent nothing in the scored time`);

  const window = [settings.warmupSeconds * 1000, run.endMs];
  const usage = hardware(stats, project, run.startedAtMs + window[0], run.startedAtMs + window[1]);
  const readings = machine.samples.filter(m => m.at >= window[0] && m.at <= window[1]);
  const mean = field => readings.length ? Math.round(sum(readings.map(m => m[field])) / readings.length * 10) / 10 : null;
  const other = Math.round((usage.services.other?.cpuPercentMean ?? 0) / machine.cpus * 10) / 10;
  const totals = {cpus: machine.cpus, busyPercentMean: mean('busy'), stolenPercentMean: mean('stolen'), otherContainersPercentMean: other};
  const unrecorded = Math.max(usage.longestGapMs, longestGap(readings.map(m => m.at), ...window));
  if (!usage.samples || !readings.length || unrecorded > HARDWARE_GAP_MS) {
    unfit.push(`Hardware use was not recorded for ${round(unrecorded / 1000)} s`);
  }
  if (other > limits.otherCpuPercent) unfit.push(`Other containers used ${other}% of the machine`);
  if (totals.stolenPercentMean > STOLEN_PERCENT) unfit.push(`The host withheld ${totals.stolenPercentMean}% of the CPU time`);

  if (checked.contradicted) unfit.push(`${checked.contradicted} gateway look-ups contradict the commit times`);
  if (!checked.confirmed && scored.some(b => b.groups.some(g => g.stored !== null))) unfit.push('No gateway look-up confirmed a commit time');
  const series = queues(joined, samples, toLoader);
  const unsampled = longestGap(series.map(q => q.atMs), 0, run.endMs);
  if (!series.length || unsampled > QUEUE_GAP_MS) unfit.push(`Waiting events were not sampled for ${round(unsampled / 1000)} s`);
  // Whatever it measured, such a run says nothing about normal operation.
  if (settings.pause && !missed.length) unfit.push('A stage was paused on purpose');

  const p95 = c => customers[c].steady?.searchable.fromFirstAttempt.p95;
  const slower = (a, b) => (p95(b) ?? Infinity) > (p95(a) ?? Infinity) ? b : a;
  return {
    verdict: unfit.length ? 'unfit' : missed.length ? 'missed' : 'pass',
    missed, unfit, unfinished, emptyAfterMs, firstMinuteScored: window[0] < FIRST_MINUTE_MS,
    worst: roster.reduce(slower),
    smallest: roster.reduce((a, b) => volume[b] <= volume[a] ? b : a),
    largest: roster.reduce((a, b) => volume[b] > volume[a] ? b : a),
    customers,
    all: Object.fromEntries(PHASES.map(p => [p, joined.filter(b => b.phase === p)]).filter(([, b]) => b.length).map(([p, b]) => [p, measure(b)])),
    clocks: {...clocks, driftLimitMs: limits.clockMs}, ownDelay: {eventsTooLate: late, scoredEvents},
    lookups: checked, hardware: {...totals, ...usage}, queues: series
  };
}

export const exitCode = verdict => ({pass: 0, missed: 3, unfit: 4})[verdict];
