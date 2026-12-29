// The fixed arrival schedule of a measured run. It depends on the settings
// only, never on an answer of the platform. No I/O, so tests need no stack.
import {pathToFileURL} from 'node:url';

const REPLAYED = 500;
// Every sender shares the loader's address, which may make 200 requests/s.
// The checks with mixed batches reserve half of that.
const MAX_REQUESTS_PER_SECOND = 90;

function number(env, name, fallback, min, max) {
  const given = env[name] === undefined || env[name] === '' ? fallback : env[name];
  const value = Number(given);
  if (!Number.isSafeInteger(value) || value < min || value > max) throw Error(`${name} must be ${min}..${max}`);
  return value;
}

export function settings(env) {
  const customers = number(env, 'TENANTS', 16, 16, 100);
  const s = {
    customers,
    rate: number(env, 'RATE', 1000, 100, 50000),
    warmupSeconds: number(env, 'WARMUP_SECONDS', 60, 0, 3600),
    steadySeconds: number(env, 'MEASURE_SECONDS', 60, 10, 86400),
    burstSeconds: number(env, 'BURST_SECONDS', 0, 0, 3600),
    batch: number(env, 'BATCH', 100, 10, REPLAYED),
    // Without a setting the largest customer sends four times as much as each other one, as in the default run.
    largestShare: env.LARGEST_PERCENT ? number(env, 'LARGEST_PERCENT', 0, 1, 90) / 100 : 4 / (customers + 3),
    drainSeconds: number(env, 'DRAIN_SECONDS', 300, 1, 3600),
    limits: {
      acceptMs: number(env, 'ACCEPT_LIMIT_MS', 2000, 1, 3600000),
      scheduleMs: number(env, 'SCHEDULE_LIMIT_MS', 2000, 1, 3600000),
      searchMs: number(env, 'SEARCH_LIMIT_MS', 10000, 1, 3600000),
      emptyMs: 1000 * number(env, 'EMPTY_LIMIT_SECONDS', 300, 1, 3600),
      clockMs: number(env, 'CLOCK_LIMIT_MS', 250, 1, 10000),
      ownDelayMs: number(env, 'OWN_DELAY_LIMIT_MS', 250, 1, 10000),
      otherCpuPercent: number(env, 'OTHER_CPU_LIMIT_PERCENT', 10, 1, 100)
    }
  };
  s.burstRate = s.burstSeconds ? number(env, 'BURST_RATE', undefined, 100, 50000) : 0;
  if (s.largestShare < 1 / customers) throw Error('LARGEST_PERCENT must be at least an equal share');
  if (REPLAYED % s.batch) throw Error('BATCH must divide ' + REPLAYED);
  if (Math.max(s.rate, s.burstRate) / s.batch > MAX_REQUESTS_PER_SECOND) {
    throw Error(`BATCH is too small. The loader can send at most ${MAX_REQUESTS_PER_SECOND} batches per second`);
  }
  s.pause = null;
  if (env.PAUSE_STAGE) {
    if (!['storage', 'publication'].includes(env.PAUSE_STAGE)) throw Error('PAUSE_STAGE must be storage or publication');
    const load = s.warmupSeconds + s.steadySeconds + s.burstSeconds;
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

export function plan(s) {
  const warmup = s.warmupSeconds * 1000;
  const steadyEnd = warmup + s.steadySeconds * 1000;
  const end = steadyEnd + s.burstSeconds * 1000;
  const beforeBurst = s.rate * steadyEnd / 1000;
  const total = beforeBurst + s.burstRate * s.burstSeconds;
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
      : steadyEnd + (arrived - beforeBurst) / s.burstRate * 1000;
  }
  const replayedBatches = REPLAYED / s.batch;
  if (other < replayedBatches || dueMs(s.customers - 1, replayedBatches - 1) >= warmup) {
    const seconds = Math.ceil(REPLAYED * (s.customers - 1) / (s.rate * (1 - s.largestShare))) + 1;
    throw Error(`WARMUP_SECONDS must be at least ${seconds}, so that the deliberate repeats stay out of the scored time`);
  }
  return {
    replayedBatches, endMs: end, warmupMs: warmup, steadyEndMs: steadyEnd,
    largest: largest * s.batch, perTenant: other * s.batch,
    batches: count, dueMs,
    phase: due => due < warmup ? 'warmup' : due < steadyEnd ? 'steady' : 'burst',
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
