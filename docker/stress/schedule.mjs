// The fixed arrival schedule of a measured run. It depends on the settings
// only, never on an answer of the platform. No I/O, so tests need no stack.
import {pathToFileURL} from 'node:url';
import {loses, LOSS_RULES, plannedLosses} from './losses.mjs';

const REPLAYED = 500;
// Every sender shares the loader's address, which may make 200 requests/s.
// The checks with mixed batches reserve half of that.
const MAX_REQUESTS_PER_SECOND = 90;
// One event in 100 is an export, and each customer has one rule for exports.
export const EVENTS_PER_ALERT = 100;
// With fewer, a 95% figure is only the slowest alert.
export const MIN_ALERTS = 20;
// The receiver keeps one small record for each alert.
export const MAX_ALERTS = 100000;
// The live reader makes one request in this time, and starts no new sample shortly before its end.
export const READER_REQUEST_MS = 65;
export const READER_ENDS_EARLY_MS = 3000;
// In this time the first events must become searchable and a sample must find one.
const READER_SAMPLE_MS = 5000;
export const FIRST_MINUTE_MS = 60000;
// Repeated attempts count from here on.
export const RETRIES_FROM_MS = 120000;
const FAULTS = ['slow', 'refuse', 'fail', 'hang', 'partial'];
const UNAPPROVED = 2;
// What the publication queue reads. A refresh of anything else would explain nothing.
const ANALYZED = ['event_publications', 'audit_events'];

// Auditors begin a little after the load. They stop before its end, so that their last
// downloads are over when the final checks begin, but never before the end of a burst.
const AUDITORS_FROM_SECONDS = 5;
const AUDITORS_END_EARLY_SECONDS = 15;
// A held report is cut shortly before the end of the load. With less time than this it would show nothing.
const HELD_ENDS_EARLY_SECONDS = 5;
const MIN_HELD_SECONDS = 60;
// What was agreed, and what its checks need. A qualification cannot be run with anything else.
const AGREED = {ACCEPT_LIMIT_MS: 2000, SCHEDULE_LIMIT_MS: 2000, SEARCH_LIMIT_MS: 10000, EMPTY_LIMIT_SECONDS: 300, DELIVERY_LIMIT_MS: 30000,
  // These decide whether a run can be judged at all.
  CLOCK_LIMIT_MS: 250, OWN_DELAY_LIMIT_MS: 250, OTHER_CPU_LIMIT_PERCENT: 10,
  // Without the first, no alert is judged. The second hides a delay.
  DELIVERY: 1, COOLDOWN_SECONDS: 0,
  // Every queue has this long to become empty. A copy has to be away for longer than Kafka waits for it.
  DRAIN_SECONDS: 300, LOST_SECONDS: 30};

function number(env, name, fallback, min, max) {
  const given = env[name] === undefined || env[name] === '' ? fallback : env[name];
  const value = Number(given);
  if (!Number.isSafeInteger(value) || value < min || value > max) throw Error(`${name} must be ${min}..${max}`);
  return value;
}

// Rules that decide what a result means. Every result names them. The first is the default, unless another one is named.
const DATABASE_MEMORY_MB = [384, 1536];
function oneOf(env, name, allowed, usual = allowed[0]) {
  const value = allowed.find(a => String(a) === (env[name] || String(usual)));
  if (value === undefined) throw Error(`${name} must be ${allowed.join(' or ')}`);
  return value;
}

export const customerName = i => 'load-' + String(i).padStart(2, '0');

// Which customers have a receiver that is not healthy, from settings such as
// "hang=3-11 refuse=12,13". One customer is never approved, in every run.
function receivers(text, customers) {
  const kinds = {[customerName(UNAPPROVED)]: 'unapproved'};
  for (const entry of text.trim().split(/\s+/).filter(Boolean)) {
    const [, kind, list] = /^([a-z]+)=(\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*)$/.exec(entry) ?? [];
    if (!FAULTS.includes(kind)) throw Error(`RECEIVERS takes ${FAULTS.join(', ')}, each with customer numbers as in hang=3-11`);
    for (const range of list.split(',')) {
      const [first, last = first] = range.split('-').map(Number);
      if (first < 1 || last > customers || last < first) throw Error(`RECEIVERS must name customers 1..${customers}`);
      for (let i = first; i <= last; i++) {
        const customer = customerName(i);
        if (i === UNAPPROVED) throw Error(`RECEIVERS cannot name ${customer}, which has no approved destination`);
        if (kinds[customer]) throw Error(`RECEIVERS names ${customer} twice`);
        kinds[customer] = kind;
      }
    }
  }
  if (Object.keys(kinds).length === customers) throw Error('RECEIVERS must leave a customer with a healthy receiver');
  return kinds;
}

export function settings(env) {
  const customers = number(env, 'TENANTS', 16, 16, 100);
  const s = {
    customers,
    rate: number(env, 'RATE', 1000, 100, 50000),
    warmupSeconds: number(env, 'WARMUP_SECONDS', 60, 0, 3600),
    steadySeconds: number(env, 'MEASURE_SECONDS', 60, 10, 86400),
    burstSeconds: number(env, 'BURST_SECONDS', 0, 0, 3600),
    // The steady load goes on for this long, so that the queues drain under it.
    afterBurstSeconds: number(env, 'AFTER_BURST_SECONDS', 0, 0, 3600),
    batch: number(env, 'BATCH', 100, 10, REPLAYED),
    // Without a setting the largest customer sends four times as much as each other one, as in the default run.
    largestShare: env.LARGEST_PERCENT ? number(env, 'LARGEST_PERCENT', 0, 1, 90) / 100 : 4 / (customers + 3),
    drainSeconds: number(env, 'DRAIN_SECONDS', AGREED.DRAIN_SECONDS, 1, 3600),
    copies: {
      intake: number(env, 'INTAKE_COPIES', 1, 1, 3),
      enrichment: number(env, 'ENRICHMENT_COPIES', 1, 1, 2),
      alerting: number(env, 'ALERTING_COPIES', 1, 1, 2),
      gateway: number(env, 'GATEWAY_COPIES', 1, 1, 2)
    },
    diagnose: number(env, 'DIAGNOSE', 0, 0, 1) === 1,
    rules: {
      loss: oneOf(env, 'LOSS_RULE', LOSS_RULES, 'relaxed'),
      databaseMemoryMb: oneOf(env, 'DATABASE_MEMORY_MB', DATABASE_MEMORY_MB),
      // What intake allows one customer. The overlay for throughput has the same defaults.
      customerEventsPerSecond: number(env, 'CUSTOMER_RATE_LIMIT', 6000, 1, 50000),
      customerBurst: number(env, 'CUSTOMER_BURST', 20000, 1, 1000000),
      // Also judges what was agreed for a burst, for the first alerts and for repeated attempts.
      qualification: number(env, 'QUALIFICATION', 0, 0, 1) === 1
    },
    limits: {
      acceptMs: number(env, 'ACCEPT_LIMIT_MS', AGREED.ACCEPT_LIMIT_MS, 1, 3600000),
      scheduleMs: number(env, 'SCHEDULE_LIMIT_MS', AGREED.SCHEDULE_LIMIT_MS, 1, 3600000),
      searchMs: number(env, 'SEARCH_LIMIT_MS', AGREED.SEARCH_LIMIT_MS, 1, 3600000),
      emptyMs: 1000 * number(env, 'EMPTY_LIMIT_SECONDS', AGREED.EMPTY_LIMIT_SECONDS, 1, 3600),
      clockMs: number(env, 'CLOCK_LIMIT_MS', AGREED.CLOCK_LIMIT_MS, 1, 10000),
      ownDelayMs: number(env, 'OWN_DELAY_LIMIT_MS', AGREED.OWN_DELAY_LIMIT_MS, 1, 10000),
      otherCpuPercent: number(env, 'OTHER_CPU_LIMIT_PERCENT', AGREED.OTHER_CPU_LIMIT_PERCENT, 1, 100)
    }
  };
  if (s.rules.qualification) {
    const changed = Object.keys(AGREED).filter(name => Number(env[name] || (name === 'DELIVERY' ? 0 : AGREED[name])) !== AGREED[name]);
    const needed = changed.map(name => `${name}=${AGREED[name]}`);
    if ((s.warmupSeconds + s.steadySeconds) * 1000 <= RETRIES_FROM_MS) {
      needed.push(`more than ${RETRIES_FROM_MS / 1000} seconds of warm-up and scored time together`);
    }
    if (env.LIVE_READER === 'off') needed.push('a live reader');
    if (env.ANALYZE_AT) needed.push('the statistics as they are, without ANALYZE_AT');
    if (needed.length) throw Error('QUALIFICATION=1 needs ' + needed.join(' and '));
  }
  s.burstRate = s.burstSeconds ? number(env, 'BURST_RATE', undefined, 100, 50000) : 0;
  if (s.afterBurstSeconds && !s.burstSeconds) throw Error('AFTER_BURST_SECONDS needs BURST_SECONDS');
  if (s.largestShare < 1 / customers) throw Error('LARGEST_PERCENT must be at least an equal share');
  if (REPLAYED % s.batch) throw Error('BATCH must divide ' + REPLAYED);
  if (Math.max(s.rate, s.burstRate) / s.batch > MAX_REQUESTS_PER_SECOND) {
    throw Error(`BATCH is too small. The loader can send at most ${MAX_REQUESTS_PER_SECOND} batches per second`);
  }
  s.delivery = number(env, 'DELIVERY', 0, 0, 1) ? {
    limitMs: number(env, 'DELIVERY_LIMIT_MS', AGREED.DELIVERY_LIMIT_MS, 1, 3600000),
    // A cooldown hides a delay, because alerts that arrive together are suppressed.
    cooldownSeconds: number(env, 'COOLDOWN_SECONDS', AGREED.COOLDOWN_SECONDS, 0, 3600),
    receivers: receivers(env.RECEIVERS ?? '', customers),
    slowMs: number(env, 'RECEIVER_SLOW_MS', 2000, 0, 60000),
    retryAfterSeconds: number(env, 'RECEIVER_RETRY_AFTER_SECONDS', 5, 0, 600)
  } : null;
  const load = s.warmupSeconds + s.steadySeconds + s.burstSeconds + s.afterBurstSeconds;
  // Both are load on the database, so they belong to the settings that a comparison looks at.
  s.auditors = number(env, 'AUDITORS', 0, 0, 1) ? {fromSeconds: AUDITORS_FROM_SECONDS,
    toSeconds: Math.max(load - AUDITORS_END_EARLY_SECONDS, s.burstSeconds ? load - s.afterBurstSeconds : 0)} : null;
  s.heldReport = null;
  const heldAt = number(env, 'HOLD_REPORT', 0, 0, 86400);
  if (heldAt) {
    s.heldReport = {atSeconds: heldAt, seconds: load - HELD_ENDS_EARLY_SECONDS - heldAt};
    if (s.heldReport.seconds < MIN_HELD_SECONDS) {
      throw Error(`HOLD_REPORT must leave ${MIN_HELD_SECONDS + HELD_ENDS_EARLY_SECONDS} seconds of the load, which lasts ${load}`);
    }
  }
  const during = env.LIVE_READER || 'warmup';
  if (!['off', 'warmup', 'scored'].includes(during)) throw Error('LIVE_READER must be off, warmup or scored');
  s.reader = during === 'off' ? null : during === 'warmup' ? {during, atSeconds: 0, seconds: s.warmupSeconds}
    : {during, atSeconds: s.warmupSeconds, seconds: s.steadySeconds};
  const lostSeconds = number(env, 'LOST_SECONDS', AGREED.LOST_SECONDS, 5, 60);
  s.losses = {lostSeconds, planned: plannedLosses(env.LOSE ?? '', {copies: s.copies, lostSeconds,
    fromSeconds: s.warmupSeconds, toSeconds: s.warmupSeconds + s.steadySeconds})};
  if (during === 'scored' && loses('gateway', env.LOSE)) throw Error('LIVE_READER cannot be scored while a copy of the gateway is lost');
  s.analyze = null;
  if (env.ANALYZE_AT) {
    const tables = env.ANALYZE_TABLES ? env.ANALYZE_TABLES.split(',') : ANALYZED;
    if (tables.some(t => !ANALYZED.includes(t))) throw Error('ANALYZE_TABLES takes ' + ANALYZED.join(','));
    s.analyze = {atSeconds: number(env, 'ANALYZE_AT', 0, 0, load), tables};
  } else if (env.ANALYZE_TABLES) throw Error('ANALYZE_TABLES needs ANALYZE_AT');
  s.pause = null;
  if (env.PAUSE_STAGE) {
    if (!['storage', 'publication'].includes(env.PAUSE_STAGE)) throw Error('PAUSE_STAGE must be storage or publication');
    s.pause = {
      stage: env.PAUSE_STAGE,
      atSeconds: number(env, 'PAUSE_AT', s.warmupSeconds + Math.floor(s.steadySeconds / 2), 0, load),
      // Zero keeps the stage paused until the result is taken.
      // Kafka takes the partitions from a worker that is stuck for five minutes.
      seconds: number(env, 'PAUSE_SECONDS', 0, 0, 240)
    };
  }
  return s;
}

// The copy that gets the first attempt of one customer's nth batch. Each copy
// gets an equal share of every customer. The customer's one sender waits for
// the answer before its next batch, so its events stay in order all the same.
export const copyFor = (customer, n, copies) => (customer + n) % copies;

export function plan(s) {
  const warmup = s.warmupSeconds * 1000;
  const steadyEnd = warmup + s.steadySeconds * 1000;
  const burstEnd = steadyEnd + s.burstSeconds * 1000;
  const end = burstEnd + s.afterBurstSeconds * 1000;
  const beforeBurst = s.rate * steadyEnd / 1000;
  const withBurst = beforeBurst + s.burstRate * s.burstSeconds;
  const total = withBurst + s.rate * s.afterBurstSeconds;
  const batches = share => Math.round(total * share / s.batch);
  const largest = batches(s.largestShare);
  const other = batches((1 - s.largestShare) / (s.customers - 1));
  if (largest * s.batch > 2000000 || other * s.batch > 500000) throw Error('Too many events for one customer');
  const count = customer => customer === 0 ? largest : other;

  // The batches of one customer are spread evenly over the arrivals. An offset
  // for each customer keeps small ones from all sending at the same moment.
  function dueMs(customer, batch) {
    const arrived = total * (batch + customer / s.customers) / count(customer);
    return arrived <= beforeBurst ? arrived / s.rate * 1000
      : arrived <= withBurst ? steadyEnd + (arrived - beforeBurst) / s.burstRate * 1000
      : burstEnd + (arrived - withBurst) / s.rate * 1000;
  }
  const replayedBatches = REPLAYED / s.batch;
  if (other < replayedBatches || dueMs(s.customers - 1, replayedBatches - 1) >= warmup) {
    const seconds = Math.ceil(REPLAYED * (s.customers - 1) / (s.rate * (1 - s.largestShare))) + 1;
    throw Error(`WARMUP_SECONDS must be at least ${seconds}, so that the deliberate repeats stay out of the scored time`);
  }
  if (s.reader) {
    // Before its first sample the reader makes two requests and one for each customer.
    const first = Math.ceil((s.customers + 2) * READER_REQUEST_MS / 1000);
    const seconds = first + (READER_SAMPLE_MS + READER_ENDS_EARLY_MS) / 1000;
    const setting = s.reader.during === 'warmup' ? 'WARMUP_SECONDS' : 'MEASURE_SECONDS';
    if (s.reader.seconds < seconds) throw Error(`${setting} must be at least ${seconds} for the live reader, or LIVE_READER must be off`);
  }
  const phase = due => due < warmup ? 'warmup' : due < steadyEnd ? 'steady' : due < burstEnd || !s.afterBurstSeconds ? 'burst' : 'afterBurst';
  if (s.delivery) {
    let all = 0;
    for (let customer = 0; customer < s.customers; customer++) {
      let scored = 0;
      for (let n = 0; n < count(customer) * s.batch; n += EVENTS_PER_ALERT, all++) {
        if (phase(dueMs(customer, Math.floor(n / s.batch))) === 'steady') scored++;
      }
      if (scored < MIN_ALERTS) {
        const each = s.rate * Math.min(s.largestShare, (1 - s.largestShare) / (s.customers - 1));
        const seconds = Math.ceil((MIN_ALERTS * EVENTS_PER_ALERT + Math.max(s.batch, EVENTS_PER_ALERT)) / each);
        throw Error(`MEASURE_SECONDS must be at least ${seconds}, so that every customer has ${MIN_ALERTS} alerts in the scored time`);
      }
    }
    if (all + s.customers > MAX_ALERTS) throw Error(`The receiver can remember at most ${MAX_ALERTS} alerts`);
  }
  return {
    replayedBatches, endMs: end, warmupMs: warmup, steadyEndMs: steadyEnd,
    largest: largest * s.batch, perTenant: other * s.batch,
    batches: count, dueMs,
    phase,
    // In the order in which one customer sends them.
    * sends(customer) {
      yield {kind: 'private', first: -1, count: 1, due: 0};
      for (let i = 0; i < count(customer); i++) {
        yield {kind: 'ordinary', first: i * s.batch, count: s.batch, due: dueMs(customer, i)};
        if (i !== replayedBatches - 1) continue;
        for (let j = 0; j < replayedBatches; j++) {
          yield {kind: 'replay', first: j * s.batch, count: s.batch, due: dueMs(customer, i)};
        }
      }
    }
  };
}

// The runner reads the volumes of both kinds of customer from here.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const p = plan(settings(process.env));
    console.log(p.perTenant, p.largest);
  } catch (error) {
    console.error(error.message);
    process.exit(2);
  }
}
