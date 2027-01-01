// The one clock of the loader, and its distance from the clock of PostgreSQL.
import {appendFileSync, readFileSync, writeFileSync} from 'node:fs';
import {createInterface} from 'node:readline';
import {setTimeout as sleep} from 'node:timers/promises';
import {pathToFileURL} from 'node:url';

const path = '/tmp/clock.json';
// Every process in the container shares this monotonic clock.
const monotonic = () => Number(process.hrtime.bigint()) / 1e6;
let anchor;

// The time of day is read once. Later times add monotonic progress to it, so
// a clock that is set during the run cannot change a duration.
export function now() {
  if (!anchor) {
    try {
      writeFileSync(path, JSON.stringify({wall: Date.now(), monotonic: monotonic()}), {mode: 0o600, flag: 'wx'});
    } catch (error) {
      if (error.code !== 'EEXIST') throw error;
    }
    anchor = JSON.parse(readFileSync(path, 'utf8'));
  }
  return anchor.wall + monotonic() - anchor.monotonic;
}

// The database answered between sent and received. The quickest answer says most.
export function offset(pings) {
  const best = pings.reduce((a, b) => b.received - b.sent < a.received - a.sent ? b : a);
  return {at: (best.sent + best.received) / 2, offsetMs: best.database - (best.sent + best.received) / 2, uncertaintyMs: (best.received - best.sent) / 2};
}

// Standard output leads to psql and standard input comes from it. Before and after
// the load one careful comparison is enough. "watch" compares once a second until psql ends.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const answers = createInterface({input: process.stdin})[Symbol.asyncIterator]();
  async function compare(times) {
    const pings = [];
    for (let i = 0; i < times; i++) {
      const sent = now();
      process.stdout.write('SELECT extract(epoch FROM clock_timestamp()) * 1000;\n');
      const {value, done} = await answers.next();
      const received = now();
      if (done) return null;
      const database = Number(value);
      if (!(database > 0)) throw Error('PostgreSQL did not tell the time');
      pings.push({sent, received, database});
    }
    return offset(pings);
  }
  if (process.argv[2] === 'watch') {
    process.stdout.on('error', () => process.exit(0));
    // Whole lines only. The result counts what is missing or broken.
    for (let sample; (sample = await compare(10)); await sleep(1000)) {
      appendFileSync('/tmp/clock-samples.txt', JSON.stringify(sample) + '\n', {mode: 0o600});
    }
  } else {
    const sample = await compare(30);
    if (!sample) throw Error('PostgreSQL did not tell the time');
    writeFileSync(`/tmp/clock-${process.argv[2]}.json`, JSON.stringify(sample), {mode: 0o600});
  }
  process.exit(0);
}
