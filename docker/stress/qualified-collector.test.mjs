// The run of the collector in the qualification starts from sound records here too, and each case breaks one
// thing in them. See qualified.test.mjs, which does it for the runs of the platform.
import assert from 'node:assert/strict';
import test from 'node:test';
import {plan} from './collector-plan.mjs';
import {exitCode, score} from './collector-score.mjs';
import {counted, coverage, editor, fields, jsonLines, LIST, nothing, printed, reported, withoutValues} from './breaks.mjs';
import {collectorRecords, START} from './sound.mjs';

const LINES = LIST.filter(line => line.env.COLLECTOR);
const sound = LINES.map(({name, env}) => ({name, env, ...look(collectorRecords(env))}));

function look(input) {
  const p = plan(input.settings), row = new Map(input.rows.map(r => [r[1], r])), stored = new Map(input.stored.map(r => [r[1], r])), accepted = new Map();
  for (const q of input.requests) if (q.kind === 'batch') for (const marker of q.accepted) accepted.set(marker, q);
  const names = Object.fromEntries(p.phases.map(({name}) => [name, []]));
  for (let n = 0; n < input.load.rows; n++) names[p.phase(p.due(n))].push('r_' + n);
  return {input, s: input.settings, p, row: m => row.get(m), stored: m => stored.get(m), accepted: m => accepted.get(m), names,
    judged: p.phases.map(({name}) => name).filter(name => name !== 'warmup')};
}

// What the gateway would have answered if these rows were stored as the records say now.
function askAgain({input}, put) {
  const list = input.stored.filter(r => r[3] !== null).sort((a, b) => a[3] - b[3]);
  const byMarker = new Map(input.stored.map(r => [r[1], r]));
  const open = input.rows.filter(([, marker]) => marker.startsWith('r_')).map(([micros, marker]) => ({time: micros / 1000, until: byMarker.get(marker)?.[3] ?? Infinity}));
  for (const q of input.reports) {
    let newest = null;
    for (const r of list) { if (r[3] > q.asked) break; if (!newest || r[2] > newest[2]) newest = r; }
    put(q, 'newest', newest?.[0] ?? null);
    const first = open.find(r => r.until > q.asked)?.time ?? Infinity;
    if (q.confirmedThrough) put(q, 'confirmedThrough', Math.min(q.confirmedThrough, first));
  }
}

const tooMany = list => Math.floor(list.length * 0.05) + 1;
const later = (run, put, marker, ms) => {
  const at = run.accepted(marker).answered + ms;
  put(run.stored(marker), 3, at);
  put(run.stored(marker), 4, at + 50);
};
const WHERE = {steady: '', margin: ' just before the stop', stopped: ' during the stop', after: ' after the restart'};

function* cases(run) {
  const {input, s, names, judged, p} = run, {limits} = s, last = names.after.at(-1), before = names.steady.at(-1);
  const drop = (put, marker) => { put(input, 'stored', input.stored.filter(r => r[1] !== marker)); askAgain(run, put); };
  const missed = (group, name, reason, change) => ({group, name, verdict: 'missed', reason, change});
  const failed = (group, name, reason, change) => ({group, name, verdict: 'failed', reason, change});
  const unfit = (group, name, reason, change) => ({group, name, verdict: 'unfit', reason, change});
  const answered = kind => input.requests.filter(q => q.kind === kind && q.status === 200);

  for (const phase of judged) {
    yield missed('searchable', `rows${WHERE[phase]} are stored just too late`, new RegExp(`^95% searchable within ${limits.searchMs + 1} ms of their acceptance${WHERE[phase]}, limit`), put => {
      for (const marker of names[phase].slice(-tooMany(names[phase]))) later(run, put, marker, limits.searchMs + 1);
      askAgain(run, put);
    });
    yield unfit('late', `rows${WHERE[phase]} are logged too late`, new RegExp(`logged too late to keep the rate${WHERE[phase]}$`), put => {
      for (const marker of names[phase].slice(0, Math.floor(names[phase].length / 100) + 1)) {
        const time = (START + p.due(Number(marker.slice(2))) + limits.lateMs + 1) * 1000;
        put(run.row(marker), 0, time);
        put(run.stored(marker), 2, time);
      }
      askAgain(run, put);
    });
  }
  // Every row has to arrive once, whenever it was logged.
  for (const phase of Object.keys(names)) {
    const marker = names[phase].at(-1);
    yield missed('unfinished', `a row of ${phase} is never stored`, /1 rows were not stored/, put => drop(put, marker));
    yield missed('unpublished', `a row of ${phase} is never published`, /1 stored events were not published/, put => put(run.stored(marker), 4, null));
    yield failed('lost', `a row of ${phase} has no receipt`, /have no receipt/, put => { const q = run.accepted(marker); put(q, 'accepted', q.accepted.filter(m => m !== marker)); });
    yield failed('lost', `a row of ${phase} is stored twice`, /stored twice/, put => put(input, 'stored', [...input.stored, run.stored(marker).with(0, 'another')]));
    yield failed('lost', `a row of ${phase} has another time`, /another time than in the log/, put => put(run.stored(marker), 2, run.stored(marker)[2] + 1));
    yield failed('refused', `a row of ${phase} is refused`, /refused a row of the load/, put => {
      const q = run.accepted(marker);
      put(q, 'accepted', q.accepted.filter(m => m !== marker));
      put(q, 'refused', [...q.refused, marker]);
      put(input, 'quarantined', [...input.quarantined, marker]);
    });
  }
  yield missed('unfinished', 'the run gave up before everything had arrived', /Not every row was accounted for/, put => put(input, 'drained', false));
  yield failed('generated', 'a row is in the log twice', /repeated ones/, put => put(input, 'rows', [...input.rows, run.row(last)]));
  yield failed('generated', 'a row is missing in the log', /were generated/, put => put(input, 'rows', input.rows.filter(r => r !== run.row(last))));
  yield failed('lost', 'a stored row was never generated', /never accepted/, put => put(input, 'stored', [...input.stored, run.stored(last).with(0, 'another').with(1, 'r_9000000')]));
  yield failed('lost', 'a delivered row was never generated', /not in the log/, put => put(run.accepted(last), 'accepted', [...run.accepted(last).accepted, 'r_9000000']));
  yield failed('refused', 'a refused row is not in quarantine', /in quarantine/, put => put(input, 'quarantined', input.quarantined.slice(1)));
  yield failed('refused', 'a row that has to be refused is accepted', /accepted a row that it had to refuse/, put => {
    const q = answered('batch').find(q => q.refused.length), [marker] = q.refused;
    put(q, 'refused', q.refused.slice(1));
    put(q, 'accepted', [...q.accepted, marker]);
    put(input, 'quarantined', input.quarantined.filter(m => m !== marker));
  });
  yield unfit('refused', 'no row was sent that has to be refused', /has? to refuse were sent/, put => {
    put(input, 'rows', input.rows.filter(r => !r[1].startsWith('x_')));
    for (const q of answered('batch')) if (q.refused.length) put(q, 'refused', []);
    put(input, 'quarantined', []);
    put(input, 'issued', 0);
    put(input, 'refusedReport', null);
  });
  yield failed('sent', 'the collector sent something unexpected', /something unexpected/, put => put(input, 'sentUnexpected', 1));
  yield failed('sent', 'the report on the whole load is not complete', /not complete/, put => put(input, 'finalReport', 'INCOMPLETE'));
  yield failed('sent', 'nobody asked for the report on the whole load', /is missing/, put => put(input, 'finalReport', null));
  yield failed('sent', 'the report does not name the refused rows', /does not name the refused rows/, put => put(input.refusedReport, 'status', 'COMPLETE'));
  yield failed('sent', 'a cycle had too many pages', /more pages than the limit/, put => {
    const at = answered('claim').at(-1).answered;
    put(input, 'requests', [...input.requests, ...Array.from({length: 44}, () => ({kind: 'verify', arrived: at, answered: at, status: 204}))]);
  });

  // A claim or a report must not cover a row that is still on its way.
  yield failed('claims', 'a claim covers a row that waits', /still waited/, put => { const q = answered('claim')[3]; put(q, 'to', q.to + 5000); });
  yield failed('claims', 'a report covers a row that waits', /not stored yet/, put => put(input.reports[60], 'confirmedThrough', input.reports[60].asked));
  yield unfit('claims', 'no report confirmed anything', /No report confirmed/, put => { for (const q of input.reports) put(q, 'confirmedThrough', null); });
  yield unfit('lookups', 'the gateway did not show a stored event', /contradict/, put => put(input.reports[60], 'newest', input.reports[20].newest));
  yield unfit('lookups', 'the gateway never showed an event', /0 of 0 look-ups/, put => { for (const q of input.reports) put(q, 'newest', null); });

  // The collector has to keep up, to rest and to catch up.
  const steady = p.of('steady'), within = (q, from, to) => q.arrived >= START + from && q.arrived < START + to;
  yield missed('behind', 'the collector was behind after one cycle', /still behind after 1 of/, put => put(answered('claim').find(q => within(q, steady.from + 1000, steady.to)), 'status', 503));
  yield missed('catchUp', 'the collector never caught up after its restart', /did not catch up/, put => { for (const q of answered('claim')) if (q.arrived > input.stop.resumedAt) put(q, 'status', 503); });
  yield unfit('behind', 'the cycles cannot be told apart', /Fewer than two cycles/, put => put(input, 'requests', [...input.requests.filter(q => q.kind !== 'verify'),
    ...Array.from({length: s.steadySeconds / 5}, (_, i) => ({kind: 'claim', status: 503, arrived: START + steady.from + i * 5000, answered: START + steady.from + i * 5000 + 5}))]));
  yield unfit('stop', 'the collector was not stopped', /was not stopped as planned/, put => put(input, 'stop', null));
  yield unfit('stop', 'the collector was stopped too late', /after the scheduled time/, put => put(input.stop, 'stoppedAt', START + p.of('stopped').from + 11001));
  yield failed('stop', 'the checkpoint moved during the stop', /not at rest/, put => put(input.samples.find(x => x.at > input.stop.stoppedAt + 5000), 'position', 1));

  // The records have to cover the whole run.
  const apart = (list, time) => list.filter(x => time(x) < steady.from + 20000 || time(x) > steady.from + 52000);
  yield unfit('samples', 'the checkpoint was not read for a while', /was not read for/, put => put(input, 'samples', apart(input.samples, x => x.at - START)));
  yield unfit('hardware', 'docker stats are missing', /Hardware use/, put => put(input, 'stats', ''));
  yield unfit('hardware', 'docker stats have a gap', /Hardware use/, put => put(input, 'stats', apart(input.stats.split('\n').filter(Boolean), line => line.split('\t')[0] * 1000 - START).join('\n')));
  yield unfit('otherCpu', 'other containers were busy', /Other containers used/, put => put(input, 'stats', input.stats.replace(/(something-else\t)[\d.]+/g, `$1${8 * limits.otherCpuPercent + 1}`)));
  yield unfit('stolen', 'the host withheld time', /withheld/, put => { for (const x of input.samples) put(x, 'stolen', 5.1); });
  yield unfit('clock', 'the clock was set', /clock moved by/, put => { for (const x of input.samples.slice(50)) put(x, 'monotonic', x.monotonic - limits.clockMs - 1); });
}

const REPORTED = 'only told, no limit was agreed', OUTCOME = 'the outcome itself';
const FIELDS = [
  ['verdict', OUTCOME], ['{violations,unfit,missed}', OUTCOME],
  ['reconciled.end.{generated,accepted,refused}', ['refused', 'generated']], ['reconciled.end.lost', ['lost']],
  ['reconciled.end.{waiting,inDelivery}', 'a full drain leaves neither, and the rows that are not stored are counted'],
  ['reconciled.stopped.lost', ['lost']], ['reconciled.stopped.*', REPORTED],
  ['stop.{stoppedMs,resumedMs}', ['stop']], ['stop.askedMs', REPORTED],
  ['unfinished', ['unfinished']], ['unpublished', ['unpublished']], ['repeated', REPORTED], ['otherRows.*', REPORTED],
  ['phases.{steady,margin,stopped,after}.storedAfterAccepted.p95', ['searchable']], ['phases.{steady,margin,stopped,after}.storedAfterAccepted.unfinished', ['unfinished']],
  ['phases.*.*', REPORTED], ['phases.*.{accepted,searchable,storedAfterAccepted}.*', 'the pause of the collector decides it, or another percentile'],
  ['most.*', REPORTED], ['catchUp.*', ['catchUp']], ['{impliedRowsPerSecond,capacityRowsPerSecond,capacityPerCycle,logRows}', REPORTED], ['keptUp', ['behind']],
  ['checks.{claims,confirming}', ['claims', 'behind']], ['checks.{lookups,contradicted}', ['lookups']], ['checks.reports', REPORTED],
  ['cycles.*.caughtUp', ['behind']], ['cycles.*.pages', ['sent']], ['cycles.*.*', REPORTED],
  ['hardware.{samples,longestGapMs}', ['hardware']], ['hardware.stolenPercentMean', ['stolen']], ['hardware.otherContainersPercentMean', ['otherCpu']], ['hardware.{cpus,busyPercentMean}', REPORTED], ['hardware.services.**', REPORTED],
  ['series.**', REPORTED]
];
const LIMITS = {searchMs: ['searchable'], clockMs: ['clock'], lateMs: ['late'], otherCpuPercent: ['otherCpu']};

const outcome = ({input}) => ({tool: 'collector', settings: input.settings, ...score(input)});
const table = result => counted(result, exitCode(result.verdict)).met ?? 0;
function tried(run, {name, change, verdict, reason}) {
  const {put, back} = editor();
  try {
    change(put);
    const result = outcome(run), reasons = [...result.violations, ...result.unfit, ...result.missed], found = [];
    if (result.verdict !== verdict) found.push(`${name}: ${result.verdict} instead of ${verdict}. ${reasons.slice(0, 3).join(' | ')}`);
    else if (reason && !reasons.some(line => reason.test(line))) found.push(`${name}: no reason like ${reason} in ${reasons.slice(0, 3).join(' | ')}`);
    if (table(result) !== (verdict === 'pass' ? 1 : 0)) found.push(`${name}: the table counts ${table(result)}`);
    return {found, result: structuredClone(result)};
  } catch (error) {
    return {found: [`${name}: ${error.stack}`]};
  } finally {
    back();
  }
}
const covered = coverage(FIELDS);
const plain = ({settings, tool, ...result}) => result;

test('there is a run of the collector in the qualification', () => assert.equal(sound.length, 1));

for (const run of sound) {
  test(`${run.name}: a sound run passes, and one broken thing is enough to fail, to miss or to be unfit`, () => {
    const {found, result: whole} = tried(run, {name: 'sound', change() {}, verdict: 'pass'}), before = fields(plain(whole));
    for (const one of cases(run)) {
      const {found: wrong, result} = tried(run, one);
      found.push(...wrong);
      covered.note(one.group, before, result && plain(result));
    }
    nothing(found);
  });

  test(`${run.name}: exactly at the limits the run passes`, () => {
    nothing(tried(run, {name: 'all rows at the limit for search', verdict: 'pass', change(put) {
      for (const phase of run.judged) for (const marker of run.names[phase]) later(run, put, marker, run.s.limits.searchMs);
      askAgain(run, put);
    }}).found);
  });

  test(`${run.name}: no value of the records can be null, missing or not a number in a run that passes`, () => {
    const {settings, ...input} = run.input, skipped = new Set();
    const found = withoutValues(input, HARMLESS, skipped, path => /^(rows|stored)\.\*$/.test(path.join('.')), () => {
      const result = outcome({input: {settings, ...input}});
      return result.verdict === 'pass' || table(result) ? ['passes'] : [];
    });
    for (const [pattern] of HARMLESS) if (!skipped.has(pattern)) found.push(`${pattern} is no value any more`);
    nothing(found);
  });

  test(`${run.name}: the table counts a run only if its exit code and its result agree`, () => {
    const found = [], result = outcome(run), expect = (what, change, exit = 0) => {
      const copy = {...result, ...change};
      if (counted(copy, exit).met) found.push(`${what} counts`);
    };
    for (const exit of [1, 2, 3, 4, 125]) expect(`exit code ${exit}`, {}, exit);
    for (const verdict of ['missed', 'unfit', 'failed', null, undefined]) expect(`verdict ${verdict}`, {verdict});
    for (const field of ['violations', 'missed', 'unfit']) for (const value of [['a reason'], null, undefined]) expect(`${field} ${value}`, {[field]: value});
    for (const unfinished of [1, null, undefined, NaN]) expect(`unfinished ${unfinished}`, {unfinished});
    for (const unpublished of [1, null, undefined, NaN]) expect(`unpublished ${unpublished}`, {unpublished});
    nothing(found);
  });
}

const HARMLESS = Object.entries({
  'stop.askedAt': REPORTED, 'requests.*.{other,reason}': 'only told', 'reports.*.status': 'only told',
  'reports.*.{newest,confirmedThrough}': 'one report can come before the first event. The cases above break all of them',
  'project': 'without it every container counts as another one', 'stats': 'the cases above break it'
});

test('every field of a result and every limit has a case that breaks it, or a reason why not', () => {
  nothing(covered.missing(sound.map(run => plain(outcome(run))), [[sound[0].s.limits, LIMITS]]));
});

const SENTENCE = {pass: /^The collector kept up, its rows were searchable in time, and every row is accounted for\.$/m,
  failed: /^A check failed\.$/m, missed: /^A limit was missed\. /m, unfit: /^This run cannot be scored\.$/m};

test('the exit code, the file, the summary and the table of a series say the same', () => {
  const runs = [], met = [];
  for (const run of sound) for (const verdict of ['pass', 'missed', 'unfit', 'failed']) {
    const {put, back} = editor(), {input} = run;
    if (verdict !== 'pass') [...cases(run)].find(c => c.verdict === verdict).change(put);
    const {exit, result, summary, errors} = reported('collector-report.mjs', run.env, {
      'rows.txt': input.rows.map(([time, marker, who]) => [time, marker || '-', who].join('\t') + '\n').join(''), 'journal.json': JSON.stringify({requests: input.requests, violations: input.sentUnexpected}),
      'samples.jsonl': jsonLines(input.samples), 'stages.txt': jsonLines(input.stored), 'reports.jsonl': jsonLines(input.reports), 'stop.json': JSON.stringify(input.stop), 'load.json': JSON.stringify(input.load),
      'final.json': JSON.stringify({quarantined: input.quarantined, position: input.finalPosition}), 'complete.json': JSON.stringify({status: input.finalReport}),
      'refused.json': JSON.stringify(input.refusedReport), 'stats.txt': input.stats
    }, [String(input.issued), input.drained ? '1' : '0']);
    back();
    const name = `${run.name}-${verdict}`;
    assert.deepEqual([exit, result?.verdict], [exitCode(verdict), verdict], `${name}: ${errors}`);
    assert.deepEqual(Object.keys(SENTENCE).filter(v => SENTENCE[v].test(summary)), [verdict], name);
    const reasons = prefix => summary.split('\n').filter(line => line.startsWith(prefix)).map(line => line.slice(prefix.length));
    assert.deepEqual([reasons('Check failed. '), reasons('Unfit to score. '), reasons('Missed. ')], [result.violations, result.unfit, result.missed], name);
    runs.push({name, n: 1, exit, result});
    met.push([name, verdict === 'pass' ? 1 : 0]);
  }
  const text = printed(runs);
  for (const [name, n] of met) assert.match(text, new RegExp(`^\\| ${name} +\\| \\d of 1 +\\| ${n} +\\|`, 'm'));
});

test('an unknown verdict is no success', () => {
  for (const verdict of [undefined, null, 'passed']) assert.equal(exitCode(verdict), 1);
});
