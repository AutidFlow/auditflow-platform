import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {settings as collectorSettings} from './collector-plan.mjs';
import {retries} from './judge.mjs';
import {LOSS_MS} from './losses.mjs';
import {copyFor, plan, settings} from './schedule.mjs';

const sends = (p, customer) => [...p.sends(customer)];
const ordinary = (p, customer) => sends(p, customer).filter(b => b.kind === 'ordinary');
const events = list => list.reduce((n, b) => n + b.count, 0);

test('the largest customer sends its share and the others split the rest', () => {
  const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40', WARMUP_SECONDS: '30', MEASURE_SECONDS: '60'}));
  assert.equal(p.largest, 36000);
  assert.equal(p.perTenant, 3600);
  assert.equal(events(ordinary(p, 0)), 36000);
  assert.equal(events(ordinary(p, 15)), 3600);
});

test('without a setting the largest customer sends four times the others', () => {
  const p = plan(settings({RATE: '1900', WARMUP_SECONDS: '40'}));
  assert.equal(p.largest, 4 * p.perTenant);
});

test('arrivals follow the rate, stay in order and do not coincide', () => {
  const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40'}));
  const due = [];
  for (let customer = 0; customer < 16; customer++) {
    const own = sends(p, customer).map(b => b.due);
    assert.deepEqual(own, [...own].sort((a, b) => a - b));
    due.push(...ordinary(p, customer).map(b => b.due));
  }
  assert.ok(Math.max(...due) < p.endMs);
  // Any ten seconds carry 10,000 events, within one batch of each customer.
  for (let t = 0; t < p.endMs; t += 10000) {
    const arrived = 100 * due.filter(d => d >= t && d < t + 10000).length;
    assert.ok(Math.abs(arrived - 10000) <= 1600, `${arrived} events from ${t} ms`);
  }
  assert.equal(new Set(due.slice(-150).map(d => d.toFixed(3))).size, 150);
});

test('a burst follows the steady time at its own rate', () => {
  const p = plan(settings({RATE: '1000', BURST_RATE: '4000', BURST_SECONDS: '10', LARGEST_PERCENT: '40'}));
  assert.equal(p.endMs, 130000);
  const all = Array.from({length: 16}, (_, i) => ordinary(p, i)).flat();
  const inBurst = events(all.filter(b => p.phase(b.due) === 'burst'));
  assert.ok(Math.abs(inBurst - 40000) <= 1600, String(inBurst));
  assert.ok(Math.abs(events(all) - 160000) <= 1600);
});

test('the steady load can go on after a burst', () => {
  const p = plan(settings({RATE: '1000', BURST_RATE: '4000', BURST_SECONDS: '10', AFTER_BURST_SECONDS: '20', LARGEST_PERCENT: '40'}));
  assert.equal(p.endMs, 150000);
  const all = Array.from({length: 16}, (_, i) => ordinary(p, i)).flat();
  const during = phase => events(all.filter(b => p.phase(b.due) === phase));
  assert.ok(Math.abs(during('burst') - 40000) <= 1600);
  assert.ok(Math.abs(during('afterBurst') - 20000) <= 1600, String(during('afterBurst')));
  assert.ok(all.every(b => b.due < p.endMs));
  assert.throws(() => settings({AFTER_BURST_SECONDS: '5'}), /AFTER_BURST_SECONDS needs BURST_SECONDS/);
});

test('a longer warm-up moves the scored time and gives the live reader more', () => {
  const s = settings({RATE: '4000', BATCH: '500', LARGEST_PERCENT: '40', WARMUP_SECONDS: '180', DELIVERY: '1'}), p = plan(s);
  assert.deepEqual([p.phase(179999), p.phase(180000), p.phase(240000), p.endMs], ['warmup', 'steady', 'burst', 240000]);
  assert.equal(s.reader.seconds, 180);
});

test('the deliberate repeats follow their originals and stay in the warm-up', () => {
  const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40'}));
  const list = sends(p, 15);
  assert.equal(list[0].kind, 'private');
  assert.deepEqual(list.slice(6, 11).map(b => [b.kind, b.first]), [0, 100, 200, 300, 400].map(n => ['replay', n]));
  assert.ok(list.filter(b => b.kind === 'replay').every(b => p.phase(b.due) === 'warmup'));
  assert.throws(() => plan(settings({RATE: '1000', LARGEST_PERCENT: '40', WARMUP_SECONDS: '5'})), /WARMUP_SECONDS must be at least 14/);
});

test('settings that cannot be kept are refused', () => {
  assert.throws(() => settings({RATE: '10000'}), /BATCH is too small/);
  assert.throws(() => settings({BATCH: '300'}), /must divide/);
  assert.throws(() => settings({LARGEST_PERCENT: '3'}), /equal share/);
  assert.throws(() => settings({BURST_SECONDS: '5'}), /BURST_RATE/);
  assert.throws(() => settings({PAUSE_STAGE: 'everything'}), /PAUSE_STAGE/);
  assert.throws(() => settings({RATE: '1e9'}), /RATE must be/);
  assert.deepEqual(settings({PAUSE_STAGE: 'storage'}).pause, {stage: 'storage', atSeconds: 90, seconds: 0});
});

test('by default the first minute on an empty database is not scored', () => {
  assert.equal(plan(settings({})).phase(59999), 'warmup');
});

test('every copy of intake gets its share of each customer', () => {
  for (const copies of [1, 2, 3]) {
    const p = plan(settings({RATE: '1000', LARGEST_PERCENT: '40', INTAKE_COPIES: String(copies)}));
    const all = Array(copies).fill(0);
    for (let customer = 0; customer < 16; customer++) {
      const own = Array(copies).fill(0);
      sends(p, customer).forEach((b, n) => {
        if (b.kind === 'ordinary' && p.phase(b.due) === 'steady') own[copyFor(customer, n, copies)] += b.count;
      });
      assert.ok(Math.max(...own) - Math.min(...own) <= 100, `customer ${customer} with ${copies} copies: ${own}`);
      own.forEach((n, copy) => { all[copy] += n; });
    }
    // Small customers do not all begin at the same copy.
    assert.ok(Math.max(...all) - Math.min(...all) <= 600, `${copies} copies: ${all}`);
  }
});

test('the number of copies has limits', () => {
  assert.deepEqual(settings({}).copies, {intake: 1, enrichment: 1, alerting: 1, gateway: 1});
  assert.deepEqual(settings({INTAKE_COPIES: '3', ENRICHMENT_COPIES: '2', ALERTING_COPIES: '2', GATEWAY_COPIES: '2'}).copies,
    {intake: 3, enrichment: 2, alerting: 2, gateway: 2});
  assert.throws(() => settings({INTAKE_COPIES: '4'}), /INTAKE_COPIES must be 1..3/);
  assert.throws(() => settings({ENRICHMENT_COPIES: '3'}), /ENRICHMENT_COPIES must be 1..2/);
  assert.throws(() => settings({GATEWAY_COPIES: '0'}), /GATEWAY_COPIES must be 1..2/);
});

test('the live reader runs in the warm-up, in the scored time or not at all', () => {
  const env = {WARMUP_SECONDS: '40', MEASURE_SECONDS: '90', BURST_RATE: '2000', BURST_SECONDS: '10'};
  assert.deepEqual(settings(env).reader, {during: 'warmup', atSeconds: 0, seconds: 40});
  assert.deepEqual(settings({...env, LIVE_READER: 'scored'}).reader, {during: 'scored', atSeconds: 40, seconds: 90});
  assert.equal(settings({...env, LIVE_READER: 'off'}).reader, null);
  assert.throws(() => settings({LIVE_READER: 'yes'}), /LIVE_READER must be off, warmup or scored/);
});

test('a phase that is too short for the live reader is refused', () => {
  const short = {RATE: '8000', BATCH: '500', WARMUP_SECONDS: '3'};
  assert.throws(() => plan(settings(short)), /WARMUP_SECONDS must be at least 10 for the live reader, or LIVE_READER must be off/);
  assert.doesNotThrow(() => plan(settings({...short, WARMUP_SECONDS: '10'})));
  assert.doesNotThrow(() => plan(settings({...short, LIVE_READER: 'off'})));
  // The checks before its first sample take longer with more customers.
  const scored = {RATE: '8000', BATCH: '500', TENANTS: '100', MEASURE_SECONDS: '10', LIVE_READER: 'scored'};
  assert.throws(() => plan(settings(scored)), /MEASURE_SECONDS must be at least 15 for the live reader/);
});

test('statistics are refreshed on purpose only when a time is given', () => {
  assert.equal(settings({}).analyze, null);
  assert.deepEqual(settings({ANALYZE_AT: '20'}).analyze, {atSeconds: 20, tables: ['event_publications', 'audit_events']});
  assert.deepEqual(settings({ANALYZE_AT: '0', ANALYZE_TABLES: 'audit_events'}).analyze, {atSeconds: 0, tables: ['audit_events']});
  assert.throws(() => settings({ANALYZE_AT: '121'}), /ANALYZE_AT must be 0..120/);
  assert.throws(() => settings({ANALYZE_AT: '1', ANALYZE_TABLES: 'customers'}), /ANALYZE_TABLES/);
  assert.throws(() => settings({ANALYZE_TABLES: 'audit_events'}), /ANALYZE_TABLES needs ANALYZE_AT/);
  assert.equal(settings({}).diagnose, false);
  assert.equal(settings({DIAGNOSE: '1'}).diagnose, true);
});

test('a loss has the agreed rule and the database its local memory until others are given', () => {
  assert.deepEqual(settings({}).rules, {loss: 'relaxed', databaseMemoryMb: 384, customerEventsPerSecond: 6000, customerBurst: 20000, qualification: false});
  assert.equal(settings({LOSS_RULE: ''}).rules.loss, 'relaxed');
  assert.deepEqual(settings({LOSS_RULE: 'strict', DATABASE_MEMORY_MB: '1536', CUSTOMER_RATE_LIMIT: '3000', CUSTOMER_BURST: '60000', QUALIFICATION: '1', DELIVERY: '1', MEASURE_SECONDS: '120'}).rules,
    {loss: 'strict', databaseMemoryMb: 1536, customerEventsPerSecond: 3000, customerBurst: 60000, qualification: true});
  assert.throws(() => settings({LOSS_RULE: 'none'}), /LOSS_RULE must be strict or relaxed/);
  // Anything else would be a third rule that nobody has proposed.
  assert.throws(() => settings({DATABASE_MEMORY_MB: '512'}), /DATABASE_MEMORY_MB must be 384 or 1536/);
});

test('a qualification refuses limits that were not agreed', () => {
  const env = {QUALIFICATION: '1', DELIVERY: '1', MEASURE_SECONDS: '120'};
  assert.doesNotThrow(() => settings({...env, SEARCH_LIMIT_MS: '10000', EMPTY_LIMIT_SECONDS: '300', COOLDOWN_SECONDS: '0'}));
  for (const [name, value, agreed] of [['ACCEPT_LIMIT_MS', '3000', 2000], ['SCHEDULE_LIMIT_MS', '3000', 2000], ['SEARCH_LIMIT_MS', '20000', 10000],
    ['EMPTY_LIMIT_SECONDS', '600', 300], ['DELIVERY_LIMIT_MS', '60000', 30000], ['CLOCK_LIMIT_MS', '1000', 250], ['OWN_DELAY_LIMIT_MS', '1000', 250],
    ['OTHER_CPU_LIMIT_PERCENT', '90', 10], ['DELIVERY', '0', 1], ['COOLDOWN_SECONDS', '60', 0],
    ['DRAIN_SECONDS', '3600', 300], ['LOST_SECONDS', '5', 30]]) {
    assert.throws(() => settings({...env, [name]: value}), {message: `QUALIFICATION=1 needs ${name}=${agreed}`}, name);
    // Without it a run may ask another question.
    assert.doesNotThrow(() => settings({...env, QUALIFICATION: '0', [name]: value}), name);
  }
  assert.throws(() => settings({QUALIFICATION: '1'}), /needs DELIVERY=1/);
});

test('a qualification refuses what would take one of its checks away', () => {
  const env = {QUALIFICATION: '1', DELIVERY: '1', MEASURE_SECONDS: '61'};
  assert.doesNotThrow(() => settings({...env, LIVE_READER: 'scored'}));
  assert.throws(() => settings({...env, LIVE_READER: 'off'}), {message: 'QUALIFICATION=1 needs a live reader'});
  assert.throws(() => settings({...env, ANALYZE_AT: '0'}), {message: 'QUALIFICATION=1 needs the statistics as they are, without ANALYZE_AT'});
  // The default durations end the load before the first batch in which repeated attempts count.
  for (const time of [{MEASURE_SECONDS: ''}, {WARMUP_SECONDS: '30', MEASURE_SECONDS: '90', BURST_RATE: '2000', BURST_SECONDS: '10'}]) {
    assert.throws(() => settings({...env, ...time}), {message: 'QUALIFICATION=1 needs more than 120 seconds of warm-up and scored time together'});
  }
});

// Every setting that series.sh knows, with a value that a qualification has to refuse or the reason why any value may stand.
const load = 'the load, which decides nothing about the checks', harder = 'only makes the run harder', named = 'the table names it';
const SETTINGS = {
  measured: {
    check: settings, base: {QUALIFICATION: '1', DELIVERY: '1', MEASURE_SECONDS: '120'},
    refused: {ACCEPT_LIMIT_MS: '3000', SCHEDULE_LIMIT_MS: '3000', SEARCH_LIMIT_MS: '20000', EMPTY_LIMIT_SECONDS: '600', DELIVERY_LIMIT_MS: '60000',
      CLOCK_LIMIT_MS: '1000', OWN_DELAY_LIMIT_MS: '1000', OTHER_CPU_LIMIT_PERCENT: '90', DRAIN_SECONDS: '3600', DELIVERY: '0', COOLDOWN_SECONDS: '60',
      LIVE_READER: 'off', ANALYZE_AT: '20', LOST_SECONDS: '5', WARMUP_SECONDS: '0', MEASURE_SECONDS: '60'},
    allowed: {QUALIFICATION: 'decides that the others are refused', LOSS_RULE: named, DATABASE_MEMORY_MB: named, CUSTOMER_RATE_LIMIT: named, CUSTOMER_BURST: named,
      RECEIVERS: named, RECEIVER_SLOW_MS: 'only for receivers that the table names', RECEIVER_RETRY_AFTER_SECONDS: 'only for receivers that the table names',
      TENANTS: load, RATE: load, BATCH: load, LARGEST_PERCENT: load, BURST_RATE: load, BURST_SECONDS: load, AFTER_BURST_SECONDS: load,
      INTAKE_COPIES: load, ENRICHMENT_COPIES: load, ALERTING_COPIES: load, GATEWAY_COPIES: load,
      AUDITORS: harder, HOLD_REPORT: harder, LOSE: harder, DIAGNOSE: harder, ANALYZE_TABLES: 'refused without ANALYZE_AT',
      PAUSE_STAGE: 'such a run cannot pass', PAUSE_AT: 'such a run cannot pass', PAUSE_SECONDS: 'such a run cannot pass'},
    // With these every setting is read.
    all: {QUALIFICATION: '0', DELIVERY: '1', BURST_RATE: '2000', BURST_SECONDS: '10', LARGEST_PERCENT: '40', ANALYZE_AT: '1', PAUSE_STAGE: 'storage'}
  },
  collector: {
    check: collectorSettings, base: {QUALIFICATION: '1'},
    refused: {SEARCH_LIMIT_MS: '20000', CLOCK_LIMIT_MS: '1000', LATE_LIMIT_MS: '2000', OTHER_CPU_LIMIT_PERCENT: '90', COLLECTOR_POLL_MS: '5000', COLLECTOR_BATCH_SIZE: '1000',
      STOP_SECONDS: '0', CATCH_UP_SECONDS: '0', REFUSED_ROWS: '0', DRAIN_SECONDS: '3600'},
    allowed: {QUALIFICATION: 'decides that the others are refused', RATE: named, WARMUP_SECONDS: load, MEASURE_SECONDS: load, HISTORY_ROWS: harder},
    all: {}
  }
};
for (const [kind, {check, base, refused, allowed, all}] of Object.entries(SETTINGS)) {
  test(`every setting of a ${kind} run is refused in a qualification if it can take a check away`, () => {
    const [, names] = new RegExp(`^${kind}=\\(([^)]*)\\)`, 'm').exec(readFileSync(new URL('series.sh', import.meta.url), 'utf8'));
    // This one chooses the runner, which does not pass it on.
    const known = names.trim().split(/\s+/).filter(name => name !== 'COLLECTOR').sort();
    assert.deepEqual([...Object.keys(refused), ...Object.keys(allowed)].sort(), known, 'a setting is not listed here');
    // One that series.sh does not know would come from the shell without a word.
    const read = new Set();
    check(new Proxy(all, {get: (env, name) => { read.add(name); return env[name]; }}));
    assert.deepEqual([...read].sort(), known, 'series.sh knows other settings than the plan');
    assert.doesNotThrow(() => check(base));
    for (const [name, value] of Object.entries(refused)) {
      assert.throws(() => check({...base, [name]: value}), /^Error: QUALIFICATION=1 needs /, name);
      assert.doesNotThrow(() => check({...base, QUALIFICATION: '0', [name]: value}), name);
    }
  });
}

test('auditors work until the end of a burst, and shortly before the end of the load at the latest', () => {
  assert.equal(settings({}).auditors, null);
  assert.equal(settings({AUDITORS: '0'}).auditors, null);
  assert.deepEqual(settings({AUDITORS: '1'}).auditors, {fromSeconds: 5, toSeconds: 105});
  const burst = {AUDITORS: '1', BATCH: '500', BURST_RATE: '6000', BURST_SECONDS: '30'};
  assert.deepEqual(settings({...burst, AFTER_BURST_SECONDS: '60'}).auditors, {fromSeconds: 5, toSeconds: 195});
  assert.deepEqual(settings({...burst, AFTER_BURST_SECONDS: '5'}).auditors, {fromSeconds: 5, toSeconds: 150});
  assert.deepEqual(settings(burst).auditors, {fromSeconds: 5, toSeconds: 150});
  assert.throws(() => settings({AUDITORS: '2'}), /AUDITORS must be 0..1/);
});

test('a held report needs time before the end of the load', () => {
  assert.equal(settings({}).heldReport, null);
  assert.deepEqual(settings({HOLD_REPORT: '180', MEASURE_SECONDS: '780'}).heldReport, {atSeconds: 180, seconds: 655});
  assert.deepEqual(settings({HOLD_REPORT: '55'}).heldReport, {atSeconds: 55, seconds: 60});
  for (const HOLD_REPORT of ['56', '900']) assert.throws(() => settings({HOLD_REPORT}), /HOLD_REPORT must leave 65 seconds of the load, which lasts 120/);
  assert.throws(() => settings({HOLD_REPORT: 'yes'}), /HOLD_REPORT must be/);
});

test('a copy is lost only within the scored time and only if another one is left', () => {
  const env = {INTAKE_COPIES: '3', GATEWAY_COPIES: '2', MEASURE_SECONDS: '200'};
  assert.deepEqual(settings(env).losses, {lostSeconds: 30, planned: []});
  assert.deepEqual(settings({...env, LOSE: 'gateway=1@160 intake=2@70', LOST_SECONDS: '20'}).losses,
    {lostSeconds: 20, planned: [{service: 'intake', copy: 2, atSeconds: 70}, {service: 'gateway', copy: 1, atSeconds: 160}]});
  assert.throws(() => settings({...env, LOSE: 'enrichment=1@70'}), /ENRICHMENT_COPIES must be at least 2/);
  assert.throws(() => settings({...env, LOSE: 'intake=2@200'}), /must begin in 60\.\.170/);
  // The live reader checks isolation and does not repeat a request that broke off.
  assert.throws(() => settings({...env, LOSE: 'gateway=1@70', LIVE_READER: 'scored'}), /LIVE_READER cannot be scored/);
});

test('the list for a qualification has the agreed load and leaves the open rules to its user', () => {
  const lines = readFileSync(new URL('qualification.list', import.meta.url), 'utf8').split(/\r?\n/).filter(line => /^[a-z]/.test(line));
  const runs = new Map(lines.map(line => {
    const [, name, text] = /^([a-z0-9-]+):(.*)$/.exec(line);
    return [name, Object.fromEntries([...text.matchAll(/([A-Z_]+)=(?:"([^"]*)"|(\S+))/g)].map(([, key, quoted, plain]) => [key, quoted ?? plain]))];
  }));
  assert.deepEqual([...runs.keys()], ['agreed', 'complete', 'customers-100', 'collector', 'headroom', 'hanging']);
  const {COLLECTOR, ...collector} = runs.get('collector');
  assert.deepEqual([COLLECTOR, collectorSettings(collector).rate, collectorSettings(collector).qualification], ['1', 250, true]);
  runs.delete('collector');
  for (const [name, env] of runs) {
    assert.ok(!('LOSS_RULE' in env || 'DATABASE_MEMORY_MB' in env), name);
    const s = settings(env), p = plan(s);
    assert.deepEqual([s.rate, s.largestShare, s.rules.qualification], [name === 'headroom' ? 6500 : 5000, 0.4, true], name);
    assert.deepEqual([s.rules.customerEventsPerSecond, s.rules.customerBurst], [3000, 60000], name);
    assert.deepEqual(s.copies, {intake: 3, enrichment: 2, alerting: 2, gateway: 2}, name);
    // Part of the scored time comes after the two minutes from which repeated attempts count.
    assert.ok(p.steadyEndMs > 120000, name);
    // Each customer has a batch there that no planned loss affects.
    const batches = Array.from({length: s.customers}, (_, customer) => ordinary(p, customer)
      .map(b => ({...b, customer, phase: p.phase(b.due), attempts: 1, attempted: b.due, accepted: b.due, confirmed: b.due}))).flat();
    const lost = s.losses.planned.map(({atSeconds}) => ({fromMs: atSeconds * 1000, toMs: atSeconds * 1000 + LOSS_MS}));
    const counted = retries(batches, lost).customers;
    assert.equal(Object.values(counted).filter(c => c.steady).length, s.customers, name);
  }
  const {burstRate, burstSeconds} = settings(runs.get('agreed'));
  assert.deepEqual([burstRate, burstSeconds], [10000, 30]);
  for (const name of ['agreed', 'complete']) {
    const s = settings(runs.get(name));
    assert.ok(s.auditors.toSeconds >= s.warmupSeconds + s.steadySeconds + s.burstSeconds, name);
  }
  assert.deepEqual(settings(runs.get('complete')).losses.planned.map(l => l.service), ['intake', 'enrichment', 'alerting', 'gateway']);
  assert.equal(settings(runs.get('customers-100')).customers, 100);
});
