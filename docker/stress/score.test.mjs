import assert from 'node:assert/strict';
import test from 'node:test';
import {percentile} from './percentiles.mjs';
import {exitCode, hardware, score} from './score.mjs';
import {settings} from './schedule.mjs';

const START = 1_700_000_000_000;

test('percentiles count events, not batches', () => {
  assert.equal(percentile([[10, 1], [900, 99]], 0.50), 900);
  assert.equal(percentile([[10, 95], [900, 5]], 0.95), 10);
  assert.equal(percentile([[10, 94], [900, 6]], 0.95), 900);
  assert.equal(percentile([[7, 0], [5, 1]], 0.99), 5);
});

test('an unfinished event is slower than any other', () => {
  assert.equal(percentile([[10, 95], [null, 5]], 0.95), 10);
  assert.equal(percentile([[10, 94], [null, 6]], 0.95), null);
  assert.equal(percentile([], 0.95), null);
});

// Two customers with ten batches of 100 each. Everything takes 100 ms to accept,
// 1 s to store and 1.5 s to publish, unless a test changes it.
function fixture(change = () => {}, env = {}) {
  const s = {...settings({MEASURE_SECONDS: '10', WARMUP_SECONDS: '1', ...env}), customers: 2};
  const batches = [];
  const stored = [];
  for (const customer of ['load-01', 'load-02']) {
    for (let i = 0; i < 10; i++) {
      const due = 1000 + i * 1000;
      batches.push({customer, kind: 'ordinary', first: i * 100, count: 100, phase: 'steady', due,
        attempted: due, accepted: due + 100, attempts: 1, refusals: {}, ownDelay: 1,
        copy: 0, tried: [1], answered: [1], acceptedBy: 0});
      // The database runs 40 ms ahead of the loader.
      stored.push([customer, i * 100, START + due + 1040, START + due + 1540, 100]);
    }
  }
  const input = {
    settings: s, project: 'p', stored, aside: [],
    run: {startedAtMs: START, endMs: 11000, batches, lookupsByGateway: [2]},
    // The reader of the warm-up ended before the scored time.
    reader: {fromMs: 10, toMs: 990, requests: 20, retries: 0, byGateway: [20]}, analyzed: [],
    samples: [{at: START + 5140, customers: {'load-01': [300, 100, 500, 0], 'load-02': [400, 0, 0, 0]}}],
    clocks: {before: {offsetMs: 40, uncertaintyMs: 5}, after: {offsetMs: 40, uncertaintyMs: 5}},
    stats: `${(START + 5000) / 1000}\tp-postgres-1\t50.0%\t100MiB / 384MiB\n`,
    machine: {cpus: 8, samples: [{at: 5000, busy: 50, stolen: 0}]},
    lookups: [{customer: 'load-01', first: 0, started: 1110, lastMissing: 1900, found: 2100, ended: 2100, errors: {}}]
  };
  change(input);
  return score(input);
}

test('a quick run passes and reports both starting points', () => {
  const r = fixture(({run}) => { for (const b of run.batches) b.attempted = b.due + 60; });
  assert.deepEqual([r.missed, r.unfit], [[], []]);
  assert.equal(r.verdict, 'pass');
  const {accepted, searchable, storedToPublished} = r.customers['load-01'].steady;
  assert.equal(accepted.fromFirstAttempt.p95, 40);
  assert.equal(accepted.fromSchedule.p95, 100);
  assert.equal(searchable.fromFirstAttempt.p99, 940);
  assert.equal(searchable.fromSchedule.p50, 1000);
  assert.equal(storedToPublished.p95, 500);
  assert.equal(r.emptyAfterMs, 500);
});

test('one slow customer fails the run although all events together would pass', () => {
  const r = fixture(({run}) => {
    const own = run.batches.filter(b => b.customer === 'load-02');
    own[3].accepted = own[3].attempted + 2500;
    // Together 95% are quick. For this customer only 90% are.
  });
  assert.equal(r.all.steady.accepted.fromFirstAttempt.p95, 100);
  assert.equal(r.customers['load-02'].steady.accepted.fromFirstAttempt.p95, 2500);
  assert.equal(r.verdict, 'missed');
  assert.match(r.missed.join(), /^load-02: 95% accepted within 2500 ms/);
});

test('a customer that cannot keep up with the schedule fails the run', () => {
  const r = fixture(({run, stored}) => {
    // One sender, 1.4 s for each batch and one batch due every second.
    let free = 0;
    for (const b of run.batches.filter(b => b.customer === 'load-02')) {
      b.attempted = Math.max(b.due, free);
      free = b.accepted = b.attempted + 1400;
      const row = stored.find(s => s[0] === b.customer && s[1] === b.first);
      [row[2], row[3]] = [START + b.accepted + 140, START + b.accepted + 640];
    }
  });
  assert.equal(r.customers['load-02'].steady.accepted.fromFirstAttempt.p95, 1400);
  assert.deepEqual(r.unfit, []);
  assert.deepEqual(r.missed, ['load-02: 95% first sent within 3600 ms of the schedule, limit 2000 ms']);
  assert.equal(r.verdict, 'missed');
});

test('an event that the gateway finds long after its commit fails the run', () => {
  // The first batch of load-01 commits at 2000 ms.
  const slow = lookup => {
    const r = fixture(({lookups}) => lookups.push({customer: 'load-01', first: 0, started: 1110, ...lookup}));
    assert.equal(r.verdict, 'missed');
    assert.match(r.missed.join(), /^1 gateway look-ups did not find a visible event within 2000 ms/);
    return r.lookups;
  };
  const found = slow({lastMissing: 1950, found: 21000, ended: 21000, errors: {500: 30, timeout: 1}});
  assert.equal(found.maxMsAfterCommit, 19000);
  assert.deepEqual(found.errors, {500: 30, timeout: 1});
  slow({lastMissing: null, found: 21000, ended: 21000, errors: {429: 30}});
  slow({lastMissing: null, found: null, ended: 21110, errors: {500: 45}});
});

test('a look-up that began after the commit or ended soon after it is not slow', () => {
  const r = fixture(({lookups}) => lookups.push(
    {customer: 'load-01', first: 0, started: 6000, lastMissing: null, found: 6050, ended: 6050, errors: {}},
    {customer: 'load-01', first: 100, started: 2110, lastMissing: 2900, found: null, ended: 2950, errors: {}}));
  assert.equal(r.verdict, 'pass');
  assert.deepEqual([r.lookups.late, r.lookups.unseen, r.lookups.tooSlow], [1, 1, 0]);
});

test('a commit that PostgreSQL shows late does not make a run unfit, but an event missing after that does', () => {
  // The first batch of load-01 commits at 2000 ms and is published at 2500.
  const missing = until => fixture(({lookups}) => lookups.push({customer: 'load-01', first: 0, started: 1110, lastMissing: until, found: until + 50, ended: until + 50, errors: {}}));
  const late = missing(2450);
  assert.deepEqual([late.verdict, late.lookups.contradicted, late.lookups.hidden.maxMs], ['pass', 0, 450]);
  const wrong = missing(2600);
  assert.equal(wrong.verdict, 'unfit');
  assert.deepEqual(wrong.unfit, ['1 gateway look-ups contradict the commit times']);
  assert.equal(wrong.lookups.contradictions[0].finishedByMs, 2500);
});

// One batch for each customer, sent at 1000 ms. The times count from there, and
// each customer has one look-up. Nothing but the publication proves a commit.
const paused = (committed, published, lastMissing) => fixture(input => {
  input.run.batches = input.run.batches.filter(b => b.first === 0);
  input.stored = input.stored.filter(([, first]) => first === 0)
    .map(([customer, first, , , count]) => [customer, first, START + 1040 + committed, START + 1040 + published, count]);
  input.samples[0].customers = {};
  input.lookups = input.run.batches.map(({customer, first}) => ({customer, first, started: 1110, errors: {},
    lastMissing: 1000 + lastMissing, found: 1100 + lastMissing, ended: 1100 + lastMissing}));
});

test('events that look-ups still missed at the limit cannot pass, whatever their commit time says', () => {
  for (const [committed, published, lastMissing] of [[9500, 13500, 13400], [7000, 11000, 10900]]) {
    const r = paused(committed, published, lastMissing);
    assert.deepEqual([r.verdict, r.unfit, r.lookups.confirmed], ['missed', [], 2]);
    const {fromFirstAttempt, atLeast, atMost} = r.customers['load-01'].steady.searchable;
    assert.deepEqual([fromFirstAttempt.p95, atLeast.p95, atMost.p95], [committed, lastMissing, published]);
    assert.equal(r.missed[0], `load-01: 95% searchable within ${committed} ms by the commit times, but look-ups show at least ${lastMissing} ms, limit 10000 ms`);
  }
});

test('a run is unfit if its records cannot decide whether events were searchable in time', () => {
  // Every look-up ended before the limit, but the first proof comes after it.
  const r = paused(9500, 13500, 9700);
  assert.deepEqual([r.verdict, r.missed], ['unfit', []]);
  assert.equal(r.unfit[0], 'load-01: 95% searchable within 9500 ms by the commit times, but only within 13500 ms for certain, limit 10000 ms');
  assert.equal(r.unfit.length, 2);
  assert.equal(paused(9500, 9900, 9700).verdict, 'pass');
  // Without a proof an event counts as visible 5 s after its commit, because a look-up that misses it later is a contradiction.
  assert.equal(paused(4000, 14000, 4200).verdict, 'pass');
  assert.equal(paused(6000, 14000, 6200).verdict, 'unfit');
});

test('a limit that was missed for certain stays missed if another customer cannot be decided', () => {
  const r = fixture(({run, stored, lookups}) => {
    for (const b of run.batches.filter(b => b.customer === 'load-02')) b.accepted = b.attempted + 2500;
    // One commit at 10500 ms for all events of load-01, published at 14500.
    for (const row of stored.filter(([customer]) => customer === 'load-01')) [row[2], row[3]] = [START + 10540, START + 14540];
    // The only later commit is published then too, so nothing proves it sooner.
    stored.at(-1)[3] = START + 14540;
    Object.assign(lookups[0], {lastMissing: 10450, found: 10600, ended: 10600});
  });
  assert.equal(r.customers['load-01'].steady.searchable.atMost.p95, 13500);
  assert.deepEqual([r.verdict, r.unfit], ['missed', []]);
  assert.deepEqual(r.missed, ['load-02: 95% accepted within 2500 ms, limit 2000 ms']);
});

test('unfinished events are listed by customer and stage and count as misses', () => {
  const r = fixture(input => {
    const [a, b] = ['load-01', 'load-02'].map(c => input.run.batches.filter(x => x.customer === c));
    Object.assign(a[9], {attempted: null, accepted: null, attempts: 0});
    a[8].accepted = null;
    b[9].accepted = b[9].due + 100;
    const drop = (customer, first) => input.stored.splice(input.stored.findIndex(s => s[0] === customer && s[1] === first), 1);
    drop('load-01', 900);
    drop('load-01', 800);
    drop('load-02', 900);
    input.aside.push(['load-02', 900, 30]);
    input.stored.find(s => s[0] === 'load-02' && s[1] === 800)[3] = null;
  });
  assert.deepEqual(r.customers['load-01'].unfinished,
    {neverAccepted: 200, acceptedNotStored: 0, storedNotPublished: 0, setAside: 0});
  assert.deepEqual(r.customers['load-02'].unfinished,
    {neverAccepted: 0, acceptedNotStored: 70, storedNotPublished: 100, setAside: 30});
  assert.equal(r.unfinished.total, 400);
  assert.equal(r.customers['load-01'].steady.searchable.fromFirstAttempt.p95, null);
  assert.equal(r.customers['load-01'].steady.searchable.fromFirstAttempt.unfinished, 200);
  assert.equal(r.emptyAfterMs, null);
  assert.equal(r.worst, 'load-01');
  assert.equal(r.verdict, 'missed');
});

test('a batch stored in two transactions counts each part at its own time', () => {
  const r = fixture(({stored}) => {
    stored[0][4] = 40;
    stored.push([stored[0][0], stored[0][1], stored[0][2] + 3000, stored[0][3] + 3000, 60]);
  }, {});
  // The look-up of that batch now contradicts its commit time.
  assert.equal(r.customers['load-01'].steady.searchable.fromFirstAttempt.p99, 4000);
  assert.equal(r.lookups.contradicted, 1);
  assert.equal(r.verdict, 'unfit');
});

test('samples say how many events wait and since when', () => {
  const {queues: [q]} = fixture();
  // At 5100 ms both have five batches due and accepted. Three and four are stored.
  assert.equal(q.atMs, 5100);
  assert.deepEqual(q.unstored, {count: 300, oldestMs: 1000, worst: {customer: 'load-01', count: 200, oldestMs: 1000}});
  assert.deepEqual(q.unpublished, {count: 100, oldestMs: 500, worst: {customer: 'load-01', count: 100, oldestMs: 500}});
  assert.deepEqual(q.unaccepted, {count: 0, oldestMs: 0, worst: null});
});

test('a run that cannot be trusted is rejected even if it met the limits', () => {
  const unfit = change => { const r = fixture(change); assert.equal(r.verdict, 'unfit'); return r.unfit.join(); };
  assert.match(unfit(i => { i.clocks.after.offsetMs = 400; }), /clocks/);
  assert.match(unfit(i => { i.clocks.before.uncertaintyMs = 300; }), /clocks/);
  assert.match(unfit(i => { i.run.batches[4].ownDelay = 800; }), /loader itself sent 100 of 2000/);
  assert.match(unfit(i => { i.stats += `${(START + 5000) / 1000}\tsomething-else\t160%\t1GiB / 2GiB\n`; }), /Other containers used 20%/);
  assert.match(unfit(i => { i.machine.samples[0].stolen = 12; }), /withheld 12%/);
  assert.match(unfit(i => { i.stats = ''; }), /not recorded/);
  assert.match(unfit(i => { i.lookups = []; }), /No gateway look-up/);
  assert.match(unfit(i => { i.lookups[0].lastMissing = null; }), /No gateway look-up/);
  assert.match(unfit(i => { i.lookups[0].found = 1500; i.lookups[0].lastMissing = 1400; }), /contradict/);
  assert.match(unfit(i => { i.samples = []; }), /not sampled/);
  // One sample of each kind at 5 s is not enough for a run of 60 s.
  const reasons = unfit(i => { i.run.endMs = 60000; });
  assert.match(reasons, /Waiting events were not sampled for 55 s/);
  assert.match(reasons, /Hardware use was not recorded for 55 s/);
});

test('the result says whether the first minute was scored', () => {
  assert.equal(fixture().firstMinuteScored, true);
  assert.equal(fixture(({settings}) => { settings.warmupSeconds = 60; }).firstMinuteScored, false);
});

test('the first minute is reported separately, whatever the length of the warm-up', () => {
  const r = fixture(({run}) => { for (const b of run.batches) if (b.first >= 400) b.due += 60000; });
  assert.deepEqual([r.customers['load-01'].firstMinute.events, r.customers['load-01'].steady.events], [400, 1000]);
  assert.equal(r.all.firstMinute.events, 800);
});

test('the result says who had a backlog when scoring began', () => {
  const clear = fixture();
  assert.deepEqual(clear.notes, []);
  assert.deepEqual([clear.customers['load-01'].atStart.backlog, clear.customers['load-01'].atStart.behindScheduleMs], [false, 0]);
  const r = fixture(({run}) => {
    // The third batch of load-02 is due after 3 s and first sent after 8.
    Object.assign(run.batches.find(b => b.customer === 'load-02' && b.first === 200), {attempted: 8000, accepted: 8100});
  }, {WARMUP_SECONDS: '6'});
  assert.deepEqual([r.customers['load-01'].atStart.backlog, r.customers['load-02'].atStart.backlog], [false, true]);
  assert.equal(r.customers['load-02'].atStart.behindScheduleMs, 3000);
  assert.deepEqual(r.notes, ['load-02 had a backlog or was behind schedule when scoring began. The scored times include that.']);
});

// The steady load ends after 6 s and the burst after 8. The load goes on until 11 s.
const burst = {WARMUP_SECONDS: '1', MEASURE_SECONDS: '10', BURST_RATE: '4000', BURST_SECONDS: '2', AFTER_BURST_SECONDS: '3', EMPTY_LIMIT_SECONDS: '5'};
const withBurst = change => fixture(input => {
  input.settings.steadySeconds = 5;
  for (const b of input.run.batches) b.phase = b.due < 6000 ? 'steady' : b.due < 8000 ? 'burst' : 'afterBurst';
  change?.(input);
}, burst);

test('a burst has a drain time for every queue while the steady load goes on', () => {
  const r = withBurst(({stored}) => {
    for (const row of stored) if (row[0] === 'load-02' && row[1] === 600) row[3] = START + 12000 + 40;
  });
  assert.equal(r.verdict, 'pass');
  assert.equal(r.drain.after, 'burst');
  assert.equal(r.drain.fromMs, 8000);
  const {unaccepted, unstored, unpublished} = r.drain.queues;
  assert.deepEqual([unaccepted.afterMs, unstored.afterMs, unpublished.afterMs, unpublished.customer], [0, 0, 4000, 'load-02']);
  // The only sample is from before the burst.
  assert.deepEqual([unpublished.most, unpublished.oldestMs], [null, null]);
  assert.deepEqual(['steady', 'burst', 'afterBurst'].map(p => r.all[p].events), [1000, 400, 600]);
});

test('a queue that needs too long after the burst misses the limit', () => {
  const r = withBurst(({stored}) => {
    for (const row of stored) if (row[0] === 'load-02' && row[1] === 600) row[3] = START + 14000 + 40;
  });
  // Seven seconds after the last event the run as a whole would still be in time.
  assert.equal(r.emptyAfterMs, 3000);
  assert.deepEqual(r.missed, ['Events to be published were drained 6000 ms after the burst, limit 5000 ms']);
  assert.equal(r.verdict, 'missed');
});

test('without a burst the drain counts from the end of the load', () => {
  const {drain} = fixture();
  assert.deepEqual([drain.after, drain.fromMs, drain.queues.unpublished.afterMs], ['load', 11000, 500]);
  assert.deepEqual([drain.queues.unpublished.most, drain.queues.unstored.oldestMs], [100, 1000]);
  assert.equal(drain.queues.undelivered, undefined);
});

test('the longest run of refusals belongs to one batch of one customer', () => {
  const r = fixture(({run}) => {
    const own = run.batches.filter(b => b.customer === 'load-02');
    own[2].refusals = {'429-event-capacity': 7, '503': 2, connection: 4};
    own[3].refusals = {'429-event-capacity': 5};
    // Refusals of the warm-up count too.
    own[0].phase = 'warmup';
    own[0].refusals = {'429-event-capacity': 3};
  });
  assert.deepEqual([r.customers['load-01'].longestRefusals, r.customers['load-02'].longestRefusals], [0, 9]);
  assert.equal(r.customers['load-02'].refusals['429-event-capacity'], 15);
});

test('auditors and a held report are named in the result', () => {
  assert.ok(fixture(undefined, {MEASURE_SECONDS: '100', AUDITORS: '1'}).notes.includes('Auditors worked from second 5 to second 86 of the load.'));
  const env = {MEASURE_SECONDS: '100', HOLD_REPORT: '20'}, held = {plannedSeconds: 76, heldSeconds: 76, megabytes: 12, ended: 'given up'};
  const r = fixture(input => { input.held = held; }, env);
  assert.ok(r.notes.includes('A report was held for 76 s from second 20 of the load.'));
  assert.deepEqual(r.heldReport, held);
  assert.match(fixture(undefined, env).unfit.join(), /No report was held as planned/);
  assert.equal('heldReport' in fixture(), false);
});

test('the use of the disk is part of the result, or the reason why it is unknown', () => {
  assert.deepEqual(fixture().hardware.disk, {unavailable: 'the loader did not record it'});
  const disk = writes => ({reads: 0, readBytes: 0, readMs: 0, writes, writtenBytes: 0, writeMs: writes, busyMs: 0, flushes: null, flushMs: null, pressureMs: null});
  const r = fixture(({machine}) => {
    machine.disk = {name: 'vda'};
    machine.samples = [{at: 4000, busy: 50, stolen: 0, disk: disk(0)}, {at: 6000, busy: 50, stolen: 0, disk: disk(100)}];
  });
  assert.equal(r.verdict, 'pass');
  assert.equal(r.hardware.disk.writesPerSecond, 50);
  assert.deepEqual([r.hardware.disk.msPerFlush, r.hardware.disk.waitingPercent], [{mean: null, slowest: null}, {mean: null, max: null}]);
});

test('a long run with many batches can be scored', () => {
  const r = fixture(({run, stored}) => {
    for (let i = 10; i < 200000; i++) {
      run.batches.push({...run.batches[9], first: i * 100});
      stored.push(['load-01', i * 100, ...stored[9].slice(2)]);
    }
  });
  assert.equal(r.emptyAfterMs, 500);
});

test('time that the platform made the loader wait does not make a run unfit', () => {
  const r = fixture(({run}) => { for (const b of run.batches) b.accepted = b.attempted + 9000; });
  assert.equal(r.verdict, 'missed');
});

test('a paused stage never passes', () => {
  assert.equal(fixture(undefined, {PAUSE_STAGE: 'storage', PAUSE_AT: '5'}).verdict, 'unfit');
});

test('impossible database contents stop the scoring', () => {
  assert.throws(() => fixture(({stored}) => stored.push([...stored[0]])), /twice/);
  assert.throws(() => fixture(({stored}) => stored.push(['load-01', 5000, 1, 1, 1])), /never sent/);
  assert.throws(() => fixture(({stored}) => { stored[0][2] = null; }), /commit times/);
});

test('hardware use adds up the copies of a service and separates other containers', () => {
  const at = START / 1000;
  const {samples, services} = hardware([
    `${at}\tp-ingestion-service-1\t40.0%\t200MiB / 512MiB`, `${at}\tp-ingestion-service-2\t20.0%\t0.5GiB / 1GiB`,
    `${at}\telse\t10%\t1MiB / 2MiB`, `${at + 5}\tp-ingestion-service-1\t0.0%\t100MiB / 512MiB`, `${at + 5}\tp-kafka-1\t--\t-- / --`,
    `${at + 500}\telse\t800%\t1MiB / 2MiB`].join('\n'), 'p', START, START + 10000);
  assert.equal(samples, 2);
  assert.deepEqual(services['ingestion-service'], {cpuPercentMean: 30, cpuPercentMax: 60, memoryMiBMax: 712});
  assert.equal(services.other.cpuPercentMax, 10);
});

test('each verdict has its own exit code', () => {
  assert.deepEqual(['pass', 'missed', 'unfit'].map(exitCode), [0, 3, 4]);
});

test('the result says what each copy got, answered and accepted', () => {
  const two = change => fixture(input => {
    input.run.batches.forEach((b, n) => {
      b.copy = n % 2;
      b.tried = b.answered = n % 2 ? [0, 1] : [1, 0];
      b.acceptedBy = n % 2;
    });
    // One batch was refused by the first copy and accepted by the second one.
    Object.assign(input.run.batches[0], {tried: [1, 1], answered: [1, 1], acceptedBy: 1, attempts: 2});
    input.run.lookupsByGateway = [2, 1];
    input.reader.byGateway = [10, 9];
    change?.(input);
  }, {INTAKE_COPIES: '2', GATEWAY_COPIES: '2'});
  const r = two();
  assert.equal(r.verdict, 'pass');
  assert.deepEqual(r.copies.intake, [
    {firstSentPercent: 50, tried: 10, answered: 10, refused: 1, acceptedEvents: 900, acceptedPercent: 45},
    {firstSentPercent: 50, tried: 11, answered: 11, refused: 0, acceptedEvents: 1100, acceptedPercent: 55}]);
  assert.deepEqual(r.copies.gateway, [{answered: 12, percent: 54.5}, {answered: 10, percent: 45.5}]);
  // A copy without load would make two copies look like one.
  const idle = two(({run}) => { for (const b of run.batches) b.answered = [1, 0]; });
  assert.deepEqual(idle.unfit, ['Copy 2 of intake answered nothing in the scored time']);
  assert.match(two(({run, reader}) => { run.lookupsByGateway = [3, 0]; reader.byGateway = [19, 0]; }).unfit.join(), /Copy 2 of the gateway gave no useful answer/);
  assert.match(two(({run}) => { for (const b of run.batches) b.copy = 0; }).unfit.join(), /Copy 1 of intake got 100% of the scored events/);
  // The second copy refuses these batches, and the first one accepts each a little later.
  const refusing = refused => two(({run}) => {
    Object.assign(run.batches[0], {tried: [1, 0], answered: [1, 0], acceptedBy: 0, attempts: 1});
    for (const b of run.batches.filter(b => b.copy === 1).slice(0, refused)) {
      Object.assign(b, {tried: [1, 1], answered: [1, 1], acceptedBy: 0, attempts: 2, accepted: b.attempted + 1200});
    }
  });
  const useless = refusing(10);
  assert.equal(useless.verdict, 'unfit');
  assert.deepEqual(useless.unfit, ['Copy 1 of intake accepted 100% of the accepted events', 'Copy 2 of intake accepted nothing in the scored time and refused 10 batches']);
  assert.deepEqual(useless.missed, []);
  assert.match(refusing(6).unfit.join(), /Copy 2 of intake accepted 20% of the accepted events/);
  // If no copy accepts anything, the limits say so.
  const none = two(({run, stored, lookups}) => {
    for (const b of run.batches) Object.assign(b, {accepted: null, acceptedBy: null});
    stored.length = lookups.length = 0;
  });
  assert.deepEqual([none.verdict, none.unfit], ['missed', []]);
});

test('a live reader outside its phase makes the comparison worthless', () => {
  const at = (env, reader) => fixture(input => { input.reader = reader; }, env).unfit;
  const ran = (fromMs, toMs) => ({fromMs, toMs, requests: 9, retries: 0, byGateway: [9]});
  assert.deepEqual(at({}, ran(0, 5900)), []);
  assert.match(at({}, ran(0, 6100)).join(), /live reader of the warm-up ran 5 s into the scored time/);
  assert.match(at({}, null).join(), /live reader did not finish/);
  const scored = {LIVE_READER: 'scored', MEASURE_SECONDS: '60'};
  assert.ok(!at(scored, ran(1100, 58000)).join().includes('reader'));
  assert.match(at(scored, ran(9000, 58000)).join(), /live reader covered 49 of 60 scored seconds/);
  assert.deepEqual(at({LIVE_READER: 'off'}, null), []);
});

test('refreshed statistics are part of the result', () => {
  const env = {ANALYZE_AT: '5'};
  const r = fixture(input => { input.analyzed = [{from: START + 5040, to: START + 5100}]; }, env);
  assert.deepEqual(r.analyzed, {fromMs: 5000, toMs: 5060});
  assert.deepEqual(r.notes, ['The statistics of event_publications and audit_events were refreshed on purpose after 5 s. The product does not do that.']);
  assert.match(fixture(undefined, env).unfit.join(), /statistics were not refreshed/);
  assert.deepEqual(fixture().notes, []);
  assert.match(fixture(undefined, {DIAGNOSE: '1'}).notes.join(), /diagnosis/);
});

// Two customers with one batch every two seconds for 200 s. Copy 2 of three is lost after 70 s, and
// the balancer sends nothing to it from 71.5 to 118 s. Everything is as quick as in the other fixture.
const LOSS = {service: 'intake', copy: 2};
const iso = ms => new Date(START + ms).toISOString();
function withLoss(change = () => {}, env = {}) {
  return fixture(input => {
    const {run, stored} = input;
    run.batches.length = stored.length = 0;
    run.endMs = 201000;
    for (const customer of ['load-01', 'load-02']) {
      for (let i = 0; i < 100; i++) {
        const due = 1000 + i * 2000, away = due >= 71500 && due < 118000;
        const copy = i % 3 === 1 && away ? 2 : i % 3, only = [0, 1, 2].map(c => c === copy ? 1 : 0);
        run.batches.push({customer, kind: 'ordinary', first: i * 100, count: 100, phase: 'steady', due, attempted: due, accepted: due + 100,
          attempts: 1, refusals: {}, ownDelay: 1, copy, tried: only, answered: only, unanswered: [], acceptedBy: copy});
        stored.push([customer, i * 100, START + due + 1040, START + due + 1540, 100]);
      }
    }
    run.service = {intake: [{copy: 1, inService: false, at: 71500}, {copy: 1, inService: true, at: 118000}], gateway: []};
    input.losses = [{...LOSS, killedAt: iso(70000), startedAt: iso(100000), healthyAt: iso(117000)}];
    input.samples = Array.from({length: 100}, (_, i) => ({at: START + i * 2000 + 40, customers: {}}));
    input.stats = Array.from({length: 40}, (_, i) => `${START / 1000 + i * 5}\tp-postgres-1\t50.0%\t100MiB / 384MiB\n`).join('');
    input.machine.samples = Array.from({length: 40}, (_, i) => ({at: i * 5000, busy: 50, stolen: 0}));
    change(input);
  }, {INTAKE_COPIES: '3', MEASURE_SECONDS: '200', LOSE: 'intake=2@70', ...env});
}
// The events of one customer that are due from one time to another become searchable this late.
const slow = (customer, from, to, ms) => ({stored}) => {
  for (const row of stored) {
    const due = 1000 + row[1] / 100 * 2000;
    if (row[0] === customer && due >= from && due < to) [row[2], row[3]] = [START + due + ms + 40, START + due + ms + 540];
  }
};

test('a run with a lost copy names its rules and what happened to the copy', () => {
  const r = withLoss();
  assert.deepEqual([r.verdict, r.missed, r.unfit], ['pass', [], []]);
  assert.deepEqual(r.rules, {loss: 'relaxed', databaseMemoryMb: 384, customerEventsPerSecond: 6000, customerBurst: 20000, qualification: false});
  assert.deepEqual(r.losses, [{...LOSS, askedMs: 70000, fromMs: 70000, toMs: 130000, startedMs: 100000, healthyMs: 117000, outMs: 71500, backMs: 118000}]);
  assert.deepEqual(r.judged.map(j => j.name), ['', ', while copy 2 of intake was lost']);
  assert.deepEqual(r.judged[1].worst.searchable, {customer: 'load-01', p95: 1000});
});

test('a delay during a loss counts, although the whole steady load hides it', () => {
  // Four of a hundred batches, but four of the thirty during the loss.
  const late = slow('load-02', 71000, 79000, 12000);
  const strict = withLoss(late, {LOSS_RULE: 'strict'});
  assert.equal(strict.customers['load-02'].steady.searchable.fromFirstAttempt.p95, 1000);
  assert.deepEqual(strict.missed, ['load-02, while copy 2 of intake was lost: 95% searchable within 12000 ms, limit 10000 ms']);
  // The agreed rule, and so the default
  const relaxed = withLoss(late);
  assert.deepEqual([relaxed.verdict, relaxed.rules.loss], ['pass', 'relaxed']);
  assert.match(withLoss(slow('load-02', 71000, 79000, 31000), {LOSS_RULE: 'relaxed'}).missed.join(), /lost: 95% searchable within 31000 ms, limit 30000 ms/);
});

test('one run states its outcome under both rules, and the chosen one decides', () => {
  const late = slow('load-02', 71000, 79000, 12000), reason = 'load-02, while copy 2 of intake was lost: 95% searchable within 12000 ms, limit 10000 ms';
  for (const loss of ['strict', 'relaxed']) {
    const r = withLoss(late, {LOSS_RULE: loss});
    assert.deepEqual(Object.entries(r.lossRules).map(([name, o]) => [name, o.verdict, o.missed]), [['strict', 'missed', [reason]], ['relaxed', 'pass', []]]);
    assert.deepEqual([r.verdict, r.missed], [r.lossRules[loss].verdict, r.lossRules[loss].missed]);
    assert.deepEqual(r.lossRules[loss].judged, r.judged);
  }
  // The relaxed rule also judges the steady load without the time of the loss.
  const {strict, relaxed} = withLoss(slow('load-01', 60000, 79000, 12000), {LOSS_RULE: 'strict'}).lossRules;
  assert.match(strict.missed.join(), /^load-01: 95% searchable within 12000 ms/);
  assert.deepEqual(relaxed.missed, withLoss(slow('load-01', 60000, 79000, 12000), {LOSS_RULE: 'relaxed'}).missed);
  // Without a loss there is nothing to decide.
  assert.equal('lossRules' in fixture(), false);
});

test('what no rule for a loss changes counts under both', () => {
  const both = change => Object.values(withLoss(change).lossRules).map(o => [o.verdict, o.missed, o.unfit]);
  const accept = both(({run}) => { for (const b of run.batches) if (b.due > 140000 && b.due < 160000) b.accepted = b.attempted + 2500; });
  assert.deepEqual(accept, Array(2).fill(['missed', ['load-01: 95% accepted within 2500 ms, limit 2000 ms', 'load-02: 95% accepted within 2500 ms, limit 2000 ms'], []]));
  for (const [verdict, , unfit] of both(({run}) => { run.service.intake.pop(); })) {
    assert.equal(verdict, 'unfit');
    assert.match(unfit.join(), /did no work after its loss/);
  }
});

test('a copy that leaves a moment before the engine saw it end left because of the loss', () => {
  const r = withLoss(input => {
    input.run.service.intake[0].at = 69980;
    input.losses[0].askedAt = iso(69700);
    const b = input.run.batches.find(b => b.customer === 'load-01' && b.first === 3400);
    Object.assign(b, {tried: [0, 1, 1], answered: [0, 0, 1], attempts: 2, unanswered: [[69000, 69980, 1]], refusals: {connection: 1}});
  });
  assert.deepEqual([r.verdict, r.unfit, r.notes], ['pass', [], []]);
  assert.equal(r.losses[0].outMs, 69980);
  assert.deepEqual(r.unanswered, {repeated: [['load-01', 3400, 100, 1]], unexplained: 0});
  // The judged minute still begins when the copy was gone.
  assert.deepEqual([r.losses[0].fromMs, r.losses[0].toMs], [70000, 130000]);
});

test('the relaxed rule changes nothing for acceptance and nothing outside the loss', () => {
  const env = {LOSS_RULE: 'relaxed'};
  const accept = withLoss(({run}) => { for (const b of run.batches) if (b.due > 71000 && b.due < 79000) b.accepted = b.attempted + 2500; }, env);
  assert.match(accept.missed.join(), /lost: 95% accepted within 2500 ms, limit 2000 ms/);
  assert.deepEqual(withLoss(slow('load-01', 140000, 160000, 12000), env).missed, ['load-01: 95% searchable within 12000 ms, limit 10000 ms']);
});

test('a loss that was not carried out or a copy that did not work again makes the run unfit', () => {
  const unfit = change => withLoss(change).unfit.join();
  assert.match(unfit(input => { input.losses = []; }), /Copy 2 of intake was not lost as planned/);
  assert.match(unfit(({run}) => { run.service.intake = []; }), /The loader went on sending to copy 2 of intake/);
  assert.match(unfit(({run}) => { run.service.intake.pop(); }), /Copy 2 of intake did no work after its loss/);
  assert.match(unfit(({run}) => {
    for (const b of run.batches) if (b.due > 118000 && b.copy === 1) Object.assign(b, {copy: 0, tried: [1, 0, 0], answered: [1, 0, 0], acceptedBy: 0});
  }), /Copy 2 of intake did no work after its loss/);
  // Before and after the loss the shares have to be equal as always.
  assert.match(unfit(({run}) => {
    for (const b of run.batches) if (b.due < 70000 && b.copy === 2) Object.assign(b, {copy: 0, tried: [1, 0, 0], answered: [1, 0, 0], acceptedBy: 0});
  }), /Copy 1 of intake got/);
});

test('a copy that leaves without being lost is noted', () => {
  const r = withLoss(({run}) => run.service.intake.push({copy: 0, inService: false, at: 150000}, {copy: 0, inService: true, at: 152000}));
  assert.deepEqual(r.notes, ['Copy 1 of intake was taken out of service after 150 s, although it was not lost.']);
});

test('the result lists the batches that Kafka can have twice', () => {
  const r = withLoss(({run}) => {
    const b = run.batches.find(b => b.customer === 'load-01' && b.first === 3500);
    Object.assign(b, {tried: [0, 1, 1], answered: [0, 0, 1], attempts: 2, unanswered: [[71000, 71200, 1]], refusals: {connection: 1}});
  });
  assert.deepEqual(r.unanswered, {repeated: [['load-01', 3500, 100, 1]], unexplained: 0});
});

test('a look-up that a lost copy of the gateway broke off is not slow', () => {
  const gateway = change => fixture(input => {
    input.run.lookupsByGateway = [5, 5];
    input.reader.byGateway = [10, 10];
    input.settings.losses.planned = [{service: 'gateway', copy: 2, atSeconds: 2}];
    input.losses = [{service: 'gateway', copy: 2, killedAt: iso(2000), startedAt: iso(32000), healthyAt: iso(40000)}];
    input.run.service = {intake: [], gateway: [{copy: 1, inService: false, at: 3000}, {copy: 1, inService: true, at: 41000}]};
    input.lookups.push({customer: 'load-01', first: 0, started: 1110, lastMissing: 1900, found: 9000, ended: 9000, errors: {timeout: 1},
      asked: [[1950, 8900, 'timeout', 1], [8950, 9000, 200, 0]]}, {customer: 'load-01', first: 900, started: 41100, lastMissing: null, found: 41200, ended: 41200, errors: {}, asked: [[41100, 41200, 200, 1]]});
    change?.(input);
  }, {GATEWAY_COPIES: '2'});
  const r = gateway();
  assert.deepEqual([r.lookups.interrupted, r.lookups.tooSlow, r.missed, r.unfit], [1, 0, [], []]);
  assert.match(gateway(({lookups}) => { lookups.pop(); }).unfit.join(), /Copy 2 of the gateway did no work after its loss/);
  assert.equal(gateway(({lookups}) => { lookups[1].asked[0][3] = 0; }).lookups.tooSlow, 1);
});

test('a qualification in which no batch counts for repeated attempts is unfit', () => {
  const qualify = ({settings}) => { settings.rules.qualification = true; };
  const reason = customer => `No batch of ${customer} counts for repeated attempts, which begin after 120 s`;
  assert.deepEqual(fixture(qualify).unfit, [reason('load-01'), reason('load-02')]);
  // The load goes on for longer, but not that of one customer.
  assert.deepEqual(withLoss(input => {
    qualify(input);
    for (const b of input.run.batches) if (b.customer === 'load-02') b.due = Math.min(b.due, 119000);
  }).unfit.filter(text => /repeated/.test(text)), [reason('load-02')]);
  assert.ok(!withLoss(qualify).unfit.some(text => /repeated/.test(text)));
  assert.deepEqual(fixture().unfit, []);
});

test('only a qualification judges the burst', () => {
  const late = ({run}) => { for (const b of run.batches) if (b.phase === 'burst' && b.customer === 'load-02') b.accepted = b.attempted + 2500; };
  assert.equal(withBurst(late).verdict, 'pass');
  const judged = withBurst(input => { input.settings.rules.qualification = true; late(input); });
  assert.deepEqual(judged.missed, ['load-02, in the burst: 95% accepted within 2500 ms, limit 2000 ms']);
  assert.equal(judged.rules.qualification, true);
});
