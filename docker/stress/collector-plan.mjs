// The settings and the fixed schedule of a collector run. No I/O except when
// it is run itself, so tests need no stack.
import {pathToFileURL} from 'node:url';

// The most pages that AgentRunner reads before it pauses again.
export const PAGES_PER_POLL = 20;

function number(env, name, fallback, min, max) {
  const value = Number(env[name] === undefined || env[name] === '' ? fallback : env[name]);
  if (!Number.isSafeInteger(value) || value < min || value > max) throw Error(`${name} must be ${min}..${max}`);
  return value;
}

// What was agreed for the collector, and the settings that it ships with. A qualification cannot be run with anything else.
const AGREED = {SEARCH_LIMIT_MS: 10000, CLOCK_LIMIT_MS: 250, LATE_LIMIT_MS: 1000, OTHER_CPU_LIMIT_PERCENT: 10, COLLECTOR_POLL_MS: 15000, COLLECTOR_BATCH_SIZE: 500,
  // Without these it proves no stop, no catching up or no refused rows, or waits longer than every queue may take.
  STOP_SECONDS: 30, CATCH_UP_SECONDS: 60, REFUSED_ROWS: 5, DRAIN_SECONDS: 300};

export function settings(env) {
  const s = {
    rate: number(env, 'RATE', 300, 1, 5000),
    warmupSeconds: number(env, 'WARMUP_SECONDS', 30, 0, 3600),
    steadySeconds: number(env, 'MEASURE_SECONDS', 60, 10, 86400),
    stopSeconds: number(env, 'STOP_SECONDS', AGREED.STOP_SECONDS, 0, 3600),
    afterSeconds: number(env, 'CATCH_UP_SECONDS', AGREED.CATCH_UP_SECONDS, 0, 3600),
    drainSeconds: number(env, 'DRAIN_SECONDS', AGREED.DRAIN_SECONDS, 1, 7200),
    refusedRows: number(env, 'REFUSED_ROWS', AGREED.REFUSED_ROWS, 0, 100),
    historyRows: number(env, 'HISTORY_ROWS', 0, 0, 1000000),
    pollMs: number(env, 'COLLECTOR_POLL_MS', AGREED.COLLECTOR_POLL_MS, 1000, 600000),
    pageRows: number(env, 'COLLECTOR_BATCH_SIZE', AGREED.COLLECTOR_BATCH_SIZE, 1, 10000),
    qualification: number(env, 'QUALIFICATION', 0, 0, 1) === 1,
    limits: {
      searchMs: number(env, 'SEARCH_LIMIT_MS', AGREED.SEARCH_LIMIT_MS, 1, 3600000),
      clockMs: number(env, 'CLOCK_LIMIT_MS', AGREED.CLOCK_LIMIT_MS, 1, 10000),
      lateMs: number(env, 'LATE_LIMIT_MS', AGREED.LATE_LIMIT_MS, 1, 10000),
      otherCpuPercent: number(env, 'OTHER_CPU_LIMIT_PERCENT', AGREED.OTHER_CPU_LIMIT_PERCENT, 1, 100)
    }
  };
  const changed = Object.keys(AGREED).filter(name => Number(env[name] || AGREED[name]) !== AGREED[name]);
  if (s.qualification && changed.length) throw Error('QUALIFICATION=1 needs ' + changed.map(name => `${name}=${AGREED[name]}`).join(' and '));
  // One cycle says nothing about whether the next one starts further behind.
  if (s.steadySeconds * 1000 < 2 * s.pollMs) throw Error('MEASURE_SECONDS must be at least two pauses of the collector');
  // The checkpoint is read every second. Its position while nothing moves has to be among the samples.
  if (s.stopSeconds && s.stopSeconds < 10) throw Error('STOP_SECONDS must be 0 or at least 10');
  // The last scored rows are collected in the cycle after them. A stop before that would lengthen their wait.
  s.marginSeconds = s.stopSeconds ? Math.ceil(2 * s.pollMs / 1000) : 0;
  if (!s.stopSeconds) s.afterSeconds = 0;
  return s;
}

export function plan(s) {
  const phases = [];
  let end = 0;
  for (const [name, seconds] of [['warmup', s.warmupSeconds], ['steady', s.steadySeconds], ['margin', s.marginSeconds],
    ['stopped', s.stopSeconds], ['after', s.afterSeconds]]) {
    phases.push({name, from: end, to: end += seconds * 1000});
  }
  const due = n => n * 1000 / s.rate;
  return {
    phases, endMs: end, rows: Math.floor(end * s.rate / 1000), due,
    phase: at => phases.find(p => at >= p.from && at < p.to)?.name,
    of: name => phases.find(p => p.name === name),
    // What the settings allow if reading and sending took no time.
    impliedRowsPerSecond: PAGES_PER_POLL * s.pageRows / (s.pollMs / 1000)
  };
}

// The alias tells each statement from all others and survives redaction. The value of the column does not.
export const LITERAL = 'must-never-leave-the-source';
export const statement = marker => `UPDATE orders AS ${marker} SET status='${LITERAL}' WHERE id=0;\n`;

// The runner takes the settings that it needs itself from here.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const s = settings(process.env);
    const p = plan(s);
    console.log(p.rows, p.of('stopped').from, p.of('stopped').to, p.endMs, s.drainSeconds, s.refusedRows, s.historyRows,
      s.pollMs, s.pageRows);
  } catch (error) {
    console.error(error.message);
    process.exit(2);
  }
}
