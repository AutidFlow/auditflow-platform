// The one clock of the loader, and its distance from the clock of PostgreSQL.
import {readFileSync, writeFileSync} from 'node:fs';
import {createInterface} from 'node:readline';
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
  return {offsetMs: best.database - (best.sent + best.received) / 2, uncertaintyMs: (best.received - best.sent) / 2};
}

// Standard output leads to psql and standard input comes from it.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const answers = createInterface({input: process.stdin})[Symbol.asyncIterator]();
  const pings = [];
  for (let i = 0; i < 30; i++) {
    const sent = now();
    process.stdout.write('SELECT extract(epoch FROM clock_timestamp()) * 1000;\n');
    const database = Number((await answers.next()).value);
    const received = now();
    if (!(database > 0)) throw Error('PostgreSQL did not tell the time');
    pings.push({sent, received, database});
  }
  writeFileSync(`/tmp/clock-${process.argv[2]}.json`, JSON.stringify(offset(pings)), {mode: 0o600});
  process.exit(0);
}
