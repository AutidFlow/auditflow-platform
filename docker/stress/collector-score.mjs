// Turns the records of a collector run into waiting times, an exact account of
// every generated row and a verdict. No I/O, so tests need no stack. Every time
// is in milliseconds. All containers read the clock of one kernel.
import {PAGES_PER_POLL, plan} from './collector-plan.mjs';
import {percentile, within} from './percentiles.mjs';
import {damagedCollectorRecords} from './records.mjs';
import {hardware} from './score.mjs';

const LATE_SHARE = 0.01;
const STOLEN_PERCENT = 5;
// PostgreSQL notes the time of a commit shortly before others can see it.
const LOOKUP_TOLERANCE_MS = 250;
const SAMPLE_GAP_MS = 10000;
const HARDWARE_GAP_MS = 30000;
const WHERE = {steady: '', margin: ' just before the stop', stopped: ' during the stop', after: ' after the restart'};
// Docker gives the collector ten seconds to end.
const STOP_LATE_MS = 11000;
const SERIES_STEP_MS = 2000;

const round = value => value === null ? null : Math.round(value);
const tenth = value => Math.round(value * 10) / 10;
const mean = values => values.length ? values.reduce((a, b) => a + b, 0) / values.length : null;
const highest = values => values.reduce((a, b) => Math.max(a, b), -Infinity);

// Null stands for a row that did not get there. It is slower than any other.
function waits(rows, field, from = 'time') {
  const values = rows.map(r => [r[field] === null ? null : r[field] - r[from], 1]);
  const at = p => round(percentile(values, p));
  return {p50: at(0.50), p95: at(0.95), p99: at(0.99), unfinished: values.filter(([v]) => v === null).length};
}

// Requests between two pauses. The collector pauses at least this long after
// each cycle, and the first thing it does after a pause is ask the platform.
export function cycles(requests, pollMs) {
  const list = [];
  let through = -Infinity;
  for (const q of requests) {
    let cycle = list.at(-1);
    if (!cycle || q.arrived - cycle.end >= 0.95 * pollMs) {
      list.push(cycle = {start: q.arrived, end: q.answered, asked: 0, rows: 0, caughtUp: false});
    }
    cycle.end = Math.max(cycle.end, q.answered);
    if (q.kind === 'verify') cycle.asked++;
    if (q.kind === 'batch' && q.status === 200) cycle.rows += q.accepted.length + q.refused.length;
    // While more rows wait, a page confirms no time after the one before it.
    if (q.kind === 'claim' && q.status === 200 && q.through > through) {
      through = q.through;
      cycle.caughtUp = true;
    }
  }
  // Each page asks before it is read and again before its checkpoint is saved.
  return list.map(({asked, ...c}) => ({...c, pages: Math.ceil(asked / 2)}));
}

export function score(input) {
  const {settings: s, load, rows: log, stored, samples, stop, reports} = input;
  const p = plan(s);
  const violations = [], unfit = damagedCollectorRecords(input), missed = [];
  if (input.sentUnexpected) {
    violations.push(`${input.sentUnexpected} times the collector sent something unexpected, or intake answered so`);
  }
  if (!Number.isFinite(load.startedAt)) throw Error('The records do not say when the load began');
  const requests = [...input.requests].sort((a, b) => a.arrived - b.arrived);

  // One record for each generated row, in the order of the log. The history in front of it is not in the records.
  const byMarker = new Map();
  const otherRows = {collector: 0, others: 0};
  let duplicates = 0;
  log.forEach(([time, marker, who], recorded) => {
    const index = s.historyRows + recorded;
    if (!marker) return void otherRows[who === 'agent' ? 'collector' : 'others']++;
    if (byMarker.has(marker)) duplicates++;
    const n = marker.startsWith('r_') ? Number(marker.slice(2)) : null;
    byMarker.set(marker, {marker, n, index, micros: time, time: time / 1000, accepted: null, refused: null, stored: null, published: null});
  });
  const everything = [...byMarker.values()];
  const rows = everything.filter(r => r.n !== null);
  if (duplicates || rows.length !== load.rows || rows.some(r => r.n >= load.rows) || everything.length !== load.rows + input.issued) {
    violations.push(`The log holds ${everything.length} generated rows and ${duplicates} repeated ones, ` +
      `but ${load.rows + input.issued} were generated`);
  }

  // What intake answered. The first receipt counts. The collector repeats a page whose checkpoint it did not save.
  let repeated = 0, unknown = 0;
  for (const q of requests) {
    if (q.kind !== 'batch' || q.status !== 200) continue;
    for (const field of ['accepted', 'refused']) for (const marker of q[field]) {
      const row = byMarker.get(marker);
      if (!row) unknown++;
      else if (row[field] !== null) repeated++;
      else row[field] = q.answered;
    }
  }
  if (unknown) violations.push(`${unknown} delivered rows are not in the log`);
  if (everything.some(r => r.accepted !== null && r.refused !== null)) violations.push('A row was both accepted and refused');

  const committed = new Map();
  let twice = 0, foreign = 0, redated = 0;
  for (const [id, marker, occurred, commit, acknowledged] of stored) {
    if (commit === null) throw Error('The database did not record commit times');
    committed.set(id, commit);
    if (!marker) continue;
    const row = byMarker.get(marker);
    if (!row || row.accepted === null) { foreign++; continue; }
    if (row.stored !== null) twice++;
    if (row.micros !== occurred) redated++;
    row.stored = commit;
    row.published = acknowledged;
  }
  if (twice) violations.push(`${twice} rows are stored twice`);
  if (foreign) violations.push(`${foreign} stored rows were never accepted`);
  if (redated) violations.push(`${redated} rows are stored with another time than in the log`);

  // The checkpoint says how many rows of the log are settled. Every one of them
  // needs a receipt. A page can also be accepted before the checkpoint has it.
  function account(position, at) {
    const counts = {generated: 0, accepted: 0, refused: 0, inDelivery: 0, waiting: 0, lost: 0};
    for (const r of everything) {
      if (r.time > at) continue;
      const settled = r.index < position;
      counts.generated++;
      if (r.accepted !== null && r.accepted <= at) {
        counts.accepted++;
        if (!settled) counts.inDelivery++;
      } else if (r.refused !== null && r.refused <= at) counts.refused++;
      else counts[settled ? 'lost' : 'waiting']++;
    }
    return counts;
  }
  const reconciled = {end: account(input.finalPosition, Infinity)};
  if (stop) {
    const lateBy = [stop.stoppedAt - load.startedAt - p.of('stopped').from, stop.resumedAt - load.startedAt - p.of('stopped').to];
    if (!within(Math.max(...lateBy), STOP_LATE_MS)) {
      unfit.push(`The collector was stopped ${round(lateBy[0] / 1000)} s and started again ${round(lateBy[1] / 1000)} s after the scheduled time`);
    }
    const held = samples.filter(x => x.at > stop.stoppedAt && x.at < stop.resumedAt);
    if (!held.length || new Set(held.map(x => x.position)).size > 1) {
      violations.push('The checkpoint was not at rest while the collector was stopped');
    } else reconciled.stopped = account(held[0].position, stop.resumedAt);
  } else if (s.stopSeconds) unfit.push('The collector was not stopped as planned');
  for (const [when, c] of Object.entries(reconciled)) {
    if (c.lost) violations.push(`${c.lost} rows before the checkpoint have no receipt (${when})`);
    if (c.generated !== c.accepted + c.refused + c.waiting + c.lost) violations.push(`The account does not add up (${when})`);
    if (c.inDelivery > s.pageRows) violations.push(`More than a page was accepted beyond the checkpoint (${when})`);
  }
  const kept = new Set(input.quarantined);
  const refused = everything.filter(r => r.refused !== null);
  if (kept.size !== refused.length || refused.some(r => !kept.has(r.marker))) {
    violations.push(`${refused.length} rows were refused and ${kept.size} are in quarantine`);
  }
  if (refused.some(r => r.n !== null)) violations.push('Intake refused a row of the load');
  if (everything.some(r => r.n === null && r.accepted !== null)) violations.push('Intake accepted a row that it had to refuse');
  // Without a full drain the runner does not send them.
  if (input.drained && input.issued < s.refusedRows) unfit.push(`${input.issued} of ${s.refusedRows} rows that intake has to refuse were sent`);

  // A claim says that everything before its end was delivered. A report also needs it to be stored.
  const ordered = [...rows].sort((a, b) => a.time - b.time);
  const firstOpen = (time, open) => ordered.find(r => r.time < time && open(r));
  const claims = requests.filter(q => q.kind === 'claim' && q.status === 200);
  const early = claims.filter(q => firstOpen(q.to, r => (r.accepted ?? r.refused ?? Infinity) > q.arrived));
  if (early.length) violations.push(`${early.length} coverage claims include a row that still waited`);
  const answers = reports.filter(q => q.confirmedThrough);
  const wrong = answers.filter(q => firstOpen(q.confirmedThrough, r => (r.stored ?? Infinity) > q.answered));
  if (wrong.length) violations.push(`${wrong.length} reports confirm a time before which a row was not stored yet`);
  if (!answers.length) unfit.push('No report confirmed any time, so the check of the coverage proves nothing');

  const steady = p.of('steady');
  const own = name => rows.filter(r => p.phase(p.due(r.n)) === name);
  const phases = {};
  for (const {name, from, to} of p.phases) {
    const part = own(name);
    if (!part.length) continue;
    const during = field => rows.filter(r => r[field] !== null && r[field] >= load.startedAt + from && r[field] < load.startedAt + to).length;
    phases[name] = {rows: part.length, generatedPerSecond: tenth(during('time') * 1000 / (to - from)),
      acceptedPerSecond: tenth(during('accepted') * 1000 / (to - from)),
      accepted: waits(part, 'accepted'), searchable: waits(part, 'stored'),
      storedAfterAccepted: waits(part.filter(r => r.accepted !== null), 'stored', 'accepted')};
  }

  // The pause of the collector decides how old a row is when it is accepted. The limit for search begins there.
  // A qualification judges everything after the warm-up, each part by itself. The other runs only report the rest.
  const judged = p.phases.filter(({name, to, from}) => to > from && (name === 'steady' || s.qualification && name !== 'warmup')).map(({name}) => name);
  for (const name of judged) {
    const where = WHERE[name];
    if (!phases[name]) unfit.push(`No row was generated${where || ' in the scored time'}`);
    else if (own(name).some(r => r.accepted !== null)) {
      const {p95: slowest} = phases[name].storedAfterAccepted;
      if (!within(slowest, s.limits.searchMs)) {
        missed.push(`95% searchable ${slowest === null ? 'never' : `within ${slowest} ms`} of their acceptance${where}, limit ${s.limits.searchMs} ms`);
      }
    }
    const late = own(name).filter(r => !within(r.time - load.startedAt - p.due(r.n), s.limits.lateMs)).length;
    if (late > LATE_SHARE * own(name).length) unfit.push(`${late} scored rows were logged too late to keep the rate${where}`);
  }

  const all = cycles(requests, s.pollMs).map(c => ({...c, fromMs: round(c.start - load.startedAt), busyMs: round(c.end - c.start),
    // How far into the log it was. MySQL has no index on it and passes all of these rows for each page.
    position: samples.filter(x => x.at <= c.end + 1000).at(-1)?.position ?? null}));
  // The cycles that collect the scored rows. The one after the scored time is the last of them.
  const scoredEnd = load.startedAt + steady.to + (s.stopSeconds ? s.marginSeconds * 1000 : 0);
  const scored = all.filter(c => c.start >= load.startedAt + steady.from && c.end < scoredEnd);
  const left = scored.filter(c => !c.caughtUp).length;
  if (scored.length < 2) unfit.push('Fewer than two cycles of the collector are in the scored time');
  if (left) missed.push(`The collector was still behind after ${left} of ${scored.length} cycles in the scored time`);
  // Only a cycle that stops at the limit of pages with rows left shows what the collector can do.
  const full = [];
  all.forEach((c, i) => {
    const next = all[i + 1];
    if (c.caughtUp || c.pages < PAGES_PER_POLL || !next || stop && c.start < stop.resumedAt && next.start > stop.stoppedAt) return;
    full.push(c.rows * 1000 / (next.start - c.start));
  });
  if (all.some(c => c.pages > PAGES_PER_POLL + 1)) violations.push('A cycle had more pages than the limit in the plan');

  const unfinished = everything.filter(r => r.refused === null && r.stored === null).length;
  if (!input.drained) missed.push('Not every row was accounted for and stored by the drain deadline');
  if (unfinished) missed.push(`${unfinished} rows were not stored when the run ended`);
  const unpublished = stored.filter(([, , , , acknowledged]) => acknowledged === null).length;
  if (unpublished) missed.push(`${unpublished} stored events were not published when the run ended`);

  let catchUp = null;
  if (stop) {
    const first = all.filter(c => c.start >= stop.resumedAt);
    const done = first.findIndex(c => c.caughtUp);
    if (done >= 0) {
      const used = first.slice(0, done + 1);
      const count = used.reduce((n, c) => n + c.rows, 0);
      const busy = used.reduce((n, c) => n + c.busyMs, 0);
      catchUp = {ms: round(used.at(-1).end - stop.resumedAt), startMs: round(used[0].start - stop.resumedAt), cycles: used.length,
        rows: count, busyMs: busy, rowsPerBusySecond: tenth(count * 1000 / Math.max(1, busy))};
    } else missed.push('The collector did not catch up after its restart');
  }
  // Without a full drain the runner does not ask for this report.
  if (input.drained && input.finalReport !== 'COMPLETE') {
    violations.push(`The report on the whole load is ${input.finalReport ?? 'missing'} and not complete after everything was stored`);
  }
  if (input.issued && !(input.refusedReport?.status === 'INCOMPLETE' && input.refusedReport.reasons.includes('EVENTS_REFUSED'))) {
    violations.push('The report does not name the refused rows as a gap');
  }

  // Counted from the records afterwards, because asking the source would add rows to its log.
  const series = [];
  const byAcceptance = rows.filter(r => r.accepted !== null).map(r => r.accepted).sort((a, b) => a - b);
  const byStorage = rows.filter(r => r.stored !== null).map(r => r.stored).sort((a, b) => a - b);
  const lastAt = Math.max(load.startedAt + p.endMs, byStorage.at(-1) ?? 0);
  let g = 0, a = 0, c = 0, k = 0;
  let firstWaiting = 0;
  for (let at = load.startedAt; at <= lastAt + SERIES_STEP_MS; at += SERIES_STEP_MS) {
    while (g < ordered.length && ordered[g].time <= at) g++;
    while (a < byAcceptance.length && byAcceptance[a] <= at) a++;
    while (c < byStorage.length && byStorage[c] <= at) c++;
    while (k + 1 < samples.length && samples[k + 1].at <= at) k++;
    while (firstWaiting < g && (ordered[firstWaiting].accepted ?? Infinity) <= at) firstWaiting++;
    series.push({atMs: at - load.startedAt, waiting: {count: g - a, oldestMs: g > a ? round(at - ordered[firstWaiting].time) : 0},
      acceptedNotStored: Math.max(0, a - c), checkpointAgeMs: samples[k]?.at <= at ? round(at - samples[k].since) : null,
      settledRowsOfLog: samples[k]?.at <= at ? samples[k].position : null});
  }
  const most = {waitingRows: highest(series.map(q => q.waiting.count)), oldestMs: highest(series.map(q => q.waiting.oldestMs)),
    checkpointAgeMs: highest(series.map(q => q.checkpointAgeMs ?? 0)), acceptedNotStored: highest(series.map(q => q.acceptedNotStored))};

  // Every container has the same clock. It must not have been set meanwhile.
  const drift = samples.map(x => x.at - x.monotonic);
  const step = samples.length ? highest(drift) + highest(drift.map(d => -d)) : null;
  if (samples.length && !within(step, s.limits.clockMs)) unfit.push(`The clock moved by ${round(step)} ms against itself`);
  const window = [load.startedAt + steady.from, load.startedAt + steady.to];
  const gap = (times, from, to) => {
    let last = from, longest = 0;
    for (const t of [...times.filter(t => t > from && t < to), to]) { longest = Math.max(longest, t - last); last = t; }
    return longest;
  };
  const unsampled = gap(samples.map(x => x.at), load.startedAt, load.startedAt + p.endMs);
  if (!within(unsampled, SAMPLE_GAP_MS)) unfit.push(`The checkpoint was not read for ${round(unsampled / 1000)} s`);
  const usage = hardware(input.stats, input.project, ...window);
  const readings = samples.filter(x => x.at >= window[0] && x.at <= window[1] && x.busy !== null);
  const other = tenth((usage.services.other?.cpuPercentMean ?? 0) / input.cpus);
  const stolen = readings.length ? tenth(mean(readings.map(x => x.stolen))) : null;
  if (!usage.samples || !within(usage.longestGapMs, HARDWARE_GAP_MS) || !readings.length || !within(gap(readings.map(x => x.at), ...window), HARDWARE_GAP_MS)) unfit.push('Hardware use was not recorded');
  if (!within(other, s.limits.otherCpuPercent)) unfit.push(`Other containers used ${other}% of the machine`);
  if (readings.length && !within(stolen, STOLEN_PERCENT)) unfit.push(`The host withheld ${stolen}% of the CPU time`);

  // The gateway lists the newest event first. Compare it with what had been committed.
  const occurred = stored.map(([id, , time, commit]) => ({id, time, commit})).sort((x, y) => x.commit - y.commit);
  const timeOf = new Map(occurred.map(e => [e.id, e.time]));
  let contradicted = 0, seen = 0, newest = -Infinity, e = 0;
  for (const q of [...reports].sort((x, y) => x.asked - y.asked)) {
    if (!q.newest) continue;
    seen++;
    while (e < occurred.length && occurred[e].commit < q.asked - LOOKUP_TOLERANCE_MS) newest = Math.max(newest, occurred[e++].time);
    if (!committed.has(q.newest) || committed.get(q.newest) > q.answered + LOOKUP_TOLERANCE_MS || timeOf.get(q.newest) < newest) contradicted++;
  }
  if (!seen || contradicted) unfit.push(`${contradicted} of ${seen} look-ups through the gateway contradict the commit times`);

  return {
    verdict: violations.length ? 'failed' : unfit.length ? 'unfit' : missed.length ? 'missed' : 'pass',
    violations, unfit, missed, reconciled,
    stop: stop && {askedMs: round(stop.askedAt - load.startedAt), stoppedMs: round(stop.stoppedAt - load.startedAt),
      resumedMs: round(stop.resumedAt - load.startedAt)}, unfinished, unpublished, repeated, otherRows, phases, most, catchUp,
    impliedRowsPerSecond: tenth(p.impliedRowsPerSecond), capacityRowsPerSecond: full.length ? tenth(mean(full)) : null,
    capacityPerCycle: full.map(tenth), keptUp: !left && scored.length >= 2, logRows: s.historyRows + log.length,
    checks: {claims: claims.length, reports: reports.length, confirming: answers.length, lookups: seen, contradicted},
    cycles: all.map(({start, end, ...rest}) => rest),
    hardware: {cpus: input.cpus, busyPercentMean: readings.length ? tenth(mean(readings.map(x => x.busy))) : null,
      stolenPercentMean: stolen, otherContainersPercentMean: other, ...usage},
    series
  };
}

// Anything that is no verdict counts as a failed check.
export const exitCode = verdict => ({pass: 0, failed: 1, missed: 3, unfit: 4})[verdict] ?? 1;
