import assert from 'node:assert/strict';
import test from 'node:test';
import {compare, describe, figures, spread} from './compare.mjs';
import {settings} from './schedule.mjs';

const phase = (accepted, searchable) => ({steady: {accepted: {fromFirstAttempt: {p95: accepted}},
  searchable: {fromFirstAttempt: {p95: searchable}}, storedToPublished: {p95: 700}}});
const queue = (count, oldestMs) => ({unpublished: {count, oldestMs}});
const result = (search, change = {}) => ({
  revision: 'abc', settings: {rate: 1000, delivery: null}, notes: [], missed: [], unfit: [], unfinished: {total: 0}, emptyAfterMs: 500,
  customers: {'load-01': {refusals: {'429-event-capacity': 2}, ...phase(40, search)}, 'load-02': {refusals: {}, ...phase(90, 300)}},
  queues: [queue(10, 100), queue(900, 4000), queue(3, 6000)], hardware: {services: {postgres: {cpuPercentMean: 120}}}, ...change
});
// With the verdict that belongs to the exit code.
const run = (name, n, exit, r) => ({name, n, exit, result: r && {verdict: {0: 'pass', 3: 'missed', 4: 'unfit'}[exit], ...r}});

test('a run is reduced to the figures of its slowest customer', () => {
  assert.deepEqual(figures(result(800)), {started: undefined, lostStarted: undefined, lostSearchable: undefined, lostDelivered: undefined, accepted: 90, searchable: 800, published: 700, delivered: undefined,
    waiting: 900, oldest: 6000, drained: undefined, empty: 500, unfinished: 0, refused: 2, database: 120});
  // Faulty receivers are not judged.
  const delivery = {customers: {'load-01': {receiver: 'healthy', steady: {delivered: {fromFirstAttempt: {p95: 640}}}},
    'load-03': {receiver: 'hang', steady: {delivered: {fromFirstAttempt: {p95: null}}}}}};
  assert.equal(figures(result(1, {delivery})).delivered, 640);
});

test('the drain of a burst is that of the slowest queue', () => {
  const drain = (after, ...times) => ({drain: {after, queues: Object.fromEntries(times.map((afterMs, i) => ['q' + i, {afterMs}]))}});
  assert.equal(figures(result(1, drain('burst', 10, 900, 0))).drained, 900);
  assert.equal(figures(result(1, drain('burst', 10, null))).drained, Infinity);
  assert.equal(figures(result(1, drain('load', 10))).drained, undefined);
});

test('an event that never finished is slower than any time', () => {
  assert.equal(figures(result(null)).searchable, Infinity);
  assert.equal(figures(result(1, {emptyAfterMs: null})).empty, Infinity);
  assert.deepEqual(spread([5, Infinity, 7]), {median: 7, low: 5, high: Infinity});
  assert.deepEqual(spread([5, Infinity]), {median: Infinity, low: 5, high: Infinity});
});

test('the median and the range come from all runs that could be scored', () => {
  assert.deepEqual(spread([9, 1, 4]), {median: 4, low: 1, high: 9});
  assert.deepEqual(spread([10, 9, 1, 4]), {median: 6.5, low: 1, high: 10});
  const {rows, excluded, revisions} = compare([
    run('base', 1, 0, result(800)), run('base', 2, 3, result(2400, {verdict: 'missed'})), run('base', 3, 0, result(1000)),
    run('base', 4, 4, result(90, {verdict: 'unfit', unfit: ['The clocks differ']})), run('base', 5, 1, result(70)), run('base', 6, 1, null),
    run('two', 1, 0, result(500, {revision: 'def', notes: ['Refreshed']}))]);
  assert.deepEqual(rows.map(r => [r.name, r.runs, r.scored, r.met]), [['base', 6, 3, 2], ['two', 1, 1, 1]]);
  assert.deepEqual(rows[0].figures.searchable, {median: 1000, low: 800, high: 2400});
  // Runs that cannot be scored or failed a check stay visible.
  assert.deepEqual(excluded, ['base, run 4: exit 4, The clocks differ', 'base, run 5: exit 1, a check failed', 'base, run 6: exit 1, no result']);
  assert.deepEqual(revisions, ['abc', 'def']);
  assert.deepEqual(rows[1].notes, ['Refreshed']);
});

test('runs with different settings are never one row of figures', () => {
  const faster = result(9000, {settings: {rate: 8000, delivery: null}});
  const {rows, mixed} = compare([run('base', 1, 0, result(10)), run('base', 2, 0, faster), run('other', 1, 0, result(10))]);
  assert.equal(rows[0].figures.searchable, null);
  assert.equal(rows[1].figures.searchable.median, 300);
  assert.deepEqual(mixed, ['base']);
  assert.deepEqual(compare([run('base', 1, 0, result(10)), run('base', 2, 1, null)]).mixed, []);
});

test('two configurations with the same settings are pointed out', () => {
  const skewed = result(10, {settings: {rate: 1000, delivery: null, largestShare: 0.4}});
  assert.deepEqual(compare([run('even', 1, 0, result(10)), run('skewed', 1, 0, result(10)), run('real', 1, 0, skewed)]).same, [['even', 'skewed']]);
});

test('runs with and without auditors or a held report are not the same configuration', () => {
  const measured = env => result(10, {settings: settings(env)});
  const base = {MEASURE_SECONDS: '300'};
  const {same, mixed} = compare([run('plain', 1, 0, measured(base)), run('auditors', 1, 0, measured({...base, AUDITORS: '1'})), run('held', 1, 0, measured({...base, HOLD_REPORT: '60'})),
    run('both', 1, 0, measured(base)), run('both', 2, 0, measured({...base, HOLD_REPORT: '60'}))]);
  assert.deepEqual([same, mixed], [[], ['both']]);
});

test('the table counts the runs that pass with either rule for a lost copy', () => {
  const outcome = verdict => ({verdict, missed: verdict === 'missed' ? ['late'] : [], unfit: verdict === 'unfit' ? ['open'] : []});
  const lossRules = (strict, relaxed) => ({rules: {loss: 'strict'}, lossRules: {strict: outcome(strict), relaxed: outcome(relaxed)}});
  const {rows} = compare([run('lost', 1, 3, result(10, lossRules('missed', 'pass'))), run('lost', 2, 0, result(10, lossRules('pass', 'pass'))),
    // The records left the strict rule open.
    run('lost', 3, 4, result(10, lossRules('unfit', 'pass'))), run('lost', 4, 3, result(10, lossRules('missed', 'missed'))),
    // A failed check counts for neither.
    run('lost', 5, 1, result(10, lossRules('pass', 'pass'))), run('base', 1, 0, result(10))]);
  assert.deepEqual(rows.map(r => r.lossRules), [{strict: 1, relaxed: 3}, null]);
});

const collected = (searchable, change) => ({tool: 'collector', revision: 'abc', violations: [], unfit: [], missed: [], unfinished: 0, unpublished: 0,
  settings: {rate: 250, pollMs: 15000, pageRows: 500, qualification: true, limits: {searchMs: 10000}},
  phases: {steady: {accepted: {p95: 800}, searchable: {p95: searchable}, storedAfterAccepted: {p95: 300}}},
  most: {waitingRows: 9000}, catchUp: {ms: 42000}, capacityRowsPerSecond: null, ...change});

test('runs of the collector have figures and rules of their own', () => {
  const {rows, excluded, same} = compare([run('base', 1, 0, result(10)), run('collector', 1, 0, collected(8000)), run('collector', 2, 3, collected(null, {catchUp: null})),
    run('collector', 3, 4, collected(1, {unfit: ['The source was late']}))]);
  assert.deepEqual(rows.map(r => [r.name, r.tool, r.scored, r.met]), [['base', 'platform', 1, 1], ['collector', 'collector', 2, 1]]);
  assert.equal(rows[1].rules, '250 rows/s, 95% searchable within 10 s of acceptance, pages of 500 rows every 15 s, all limits of the qualification');
  assert.deepEqual(rows[1].figures.searchable, {median: Infinity, low: 8000, high: Infinity});
  assert.deepEqual([rows[1].figures.caughtUp.median, rows[1].figures.waitingRows.median, rows[1].figures.capacity], [42000, 9000, null]);
  assert.deepEqual([excluded, same], [['collector, run 3: exit 4, The source was late'], []]);
});

test('a run whose exit code and result contradict each other counts nowhere', () => {
  const lost = (chosen, change) => result(10, {rules: {loss: 'strict'}, lossRules: {strict: {verdict: chosen, missed: chosen === 'missed' ? ['late'] : [], unfit: []}, relaxed: {verdict: 'pass', missed: [], unfit: []}}, ...change});
  const none = (exit, r, reason) => {
    const {rows: [row], excluded} = compare([run('base', 1, exit, r)]);
    assert.deepEqual([row.scored, row.met, row.lossRules && Object.values(row.lossRules)], [0, 0, null]);
    assert.match(excluded.join(), reason);
  };
  none(0, result(10, {verdict: 'missed'}), /exit 0, but its result says missed/);
  none(3, result(10, {verdict: 'pass'}), /exit 3, but its result says pass/);
  none(0, result(10, {missed: ['late']}), /does not show that it met all limits/);
  none(0, result(10, {emptyAfterMs: null}), /does not show/);
  none(0, collected(10, {unfinished: 1}), /does not show/);
  none(3, lost('pass'), /something else for the rule that was chosen/);
  // An alert that never arrived counts against either rule, whatever the result says about them.
  const settled = {settings: {delivery: {}}, delivery: {waiting: 0, customers: {}}};
  assert.deepEqual(compare([run('base', 1, 3, lost('missed', settled))]).rows[0].lossRules, {strict: 0, relaxed: 1});
  assert.deepEqual(compare([run('base', 1, 3, lost('missed', {...settled, delivery: {waiting: 1, customers: {}}}))]).rows[0].lossRules, {strict: 0, relaxed: 0});
});

test('a configuration without a scored run has no figures', () => {
  const {rows} = compare([run('base', 1, 1, null)]);
  assert.equal(rows[0].scored, 0);
  assert.equal(rows[0].figures.searchable, null);
});

test('the table names the rules of each configuration', () => {
  // Nobody has agreed to some of the limits, so a pass must not claim that.
  const limits = 'all limits of the qualification (working values, not agreed: repeated attempts at most 1% in steady load and 5% in the burst, '
    + "acceptance at most 10 s after the first attempt, at most half of the auditors' requests refused again, "
    + 'the first two without the first two minutes and the batches that a loss affected)';
  const rules = {loss: 'relaxed', databaseMemoryMb: 1536, customerEventsPerSecond: 3000, customerBurst: 60000, qualification: true};
  const {rows} = compare([run('new', 1, 0, result(10, {rules})), run('old', 1, 0, result(10)), run('none', 1, 1, null)]);
  assert.deepEqual(rows.map(r => r.rules), ['loss relaxed, database 1536 MB, customer 3000/s and 60000 at once, ' + limits, 'unknown', 'unknown']);
  assert.equal(describe({...rules, loss: 'strict', qualification: false}), 'loss strict, database 1536 MB, customer 3000/s and 60000 at once, limits of the steady load only');
});

test('the table names the receivers whose alerts are not judged', () => {
  const rules = {loss: 'strict', databaseMemoryMb: 384, customerEventsPerSecond: 3000, customerBurst: 60000, qualification: true};
  const ruleOf = env => compare([run('new', 1, 0, result(10, {rules, settings: settings({DELIVERY: '1', TENANTS: '40', BATCH: '500', MEASURE_SECONDS: '120', ...env})}))]).rows[0].rules;
  // load-02 has no approved destination in any run.
  assert.match(ruleOf({}), /, all limits of the qualification \(working values, not agreed: [^()]+\)$/);
  assert.match(ruleOf({RECEIVERS: 'hang=3-22 slow=23'}), / a loss affected\), but alerts not judged for load-03 to load-22 \(hang\), load-23 \(slow\)$/);
  assert.match(ruleOf({RECEIVERS: 'refuse=1,4,5,9'}), /not judged for load-01 \(refuse\), load-04 to load-05 \(refuse\), load-09 \(refuse\)$/);
  // The load of the headroom was not agreed either.
  assert.match(ruleOf({RATE: '6500'}), /\), 6500 events\/s as a working value for the headroom$/);
  assert.doesNotMatch(ruleOf({RATE: '5000'}), /headroom/);
});

test('the slowest part of a run that lost a copy is a figure of its own', () => {
  const part = (searchable, firstSent, delivered) => ({name: ', while copy 1 of intake was lost', worst: {searchable: {p95: searchable}, firstSent: {p95: firstSent}, delivered: {p95: delivered}}});
  const f = figures(result(800, {losses: [{}, {}], judged: [{name: '', worst: {firstSent: {p95: 40}}}, part(9000, 1500, 12000), part(12000, null, 11000)]}));
  assert.deepEqual([f.started, f.lostSearchable, f.lostStarted, f.lostDelivered], [40, 12000, Infinity, 12000]);
  assert.equal(figures(result(800)).lostSearchable, undefined);
});
